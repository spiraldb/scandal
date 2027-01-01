//! Field mask extraction for open `BoundExpression` filters,
//! projections, and aggregates (`GetItem`, `Select`, `ListTransform`, and `DynamicExpression`),
//! plus depth-arbitrary [`rebind_bound_expr`] for pruned nested `List<Struct>` / `Struct` schemas.

use std::borrow::Cow;

use rustc_hash::FxHashSet;
use vortex_array::ArrayRef;
use vortex_array::dtype::{DType, Field, FieldMask, FieldName, FieldPath};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar_fn::ScalarFnVTableExt;
use vortex_array::scalar_fn::builtin::pack::Pack;
use vortex_error::{VortexResult, vortex_err};
use vortex_expr::traversal::{FoldDownContext, FoldUp, NodeExt, NodeFolderContext};
use vortex_expr::{ArrayExprExt, BoundLambda, Expression, Lambda};
use vortex_functions::list_transform::{ListTransform, ListTransformOptions};
use vortex_functions::select::Select;

use crate::plan::{BoundFieldExt, FieldMaskExt, UnnestSpec, field_step};

/// Partitioned parent and element [`FieldMask`]s extracted for [`UnnestSpec`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnnestMaskSplit {
    /// Virtual input in bound schema order, narrowed to post-filter and projection demand.
    /// Constant expressions may have no root at all.
    pub virtual_input: Option<DType>,
    /// Element-scoped masks needed by `UnnestSpec::element_filter` (`root()` = element).
    pub elem_filter_masks: Vec<FieldMask>,
    /// Fields needed by the element filter, post-filter or projection.
    pub elem_total_masks: Vec<FieldMask>,
    pub project_element: bool,
    pub project_parent: bool,
}

/// Dependencies of a projection or a list expansion.
pub(crate) struct ScanMasks;

impl ScanMasks {
    /// Only a final empty select on a required root can synthesize its output.
    pub(crate) fn compute_for_emit(expr: &BoundExpression) -> Vec<FieldMask> {
        if expr.as_opt::<Select>().is_some()
            && expr.child(0).is_root()
            && !expr.child(0).dtype().is_nullable()
            && expr
                .dtype()
                .as_struct_fields_opt()
                .is_some_and(|sf| sf.nfields() == 0)
        {
            return vec![];
        }
        Self::referenced_field_masks(expr)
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

    fn referenced_field_paths_ordered(expr: &BoundExpression) -> VortexResult<Vec<FieldPath>> {
        let mut collector = ReferencedFieldPaths::default();
        expr.clone()
            .fold_context(&vec![FieldPath::root()], &mut collector)?;
        Ok(collector.finish())
    }

    pub(crate) fn find_root_in_expr(expr: &BoundExpression) -> Option<&DType> {
        if expr.is_root() {
            return Some(expr.dtype());
        }
        expr.children().iter().find_map(Self::find_root_in_expr)
    }

    /// Trace observed output paths through aliases and field references.
    /// A computation can inspect all its operands, even where its result is
    /// only partly used. Never substitute a projection for that computation.
    fn observed(expr: &BoundExpression, wanted: &[FieldMask]) -> Vec<FieldMask> {
        if wanted.is_empty() || wanted.iter().any(FieldMask::matches_all) {
            return Self::referenced_field_masks(expr);
        }
        if let Some(pack) = expr.as_opt::<Pack>() {
            return pack
                .names
                .iter()
                .zip(expr.children())
                .flat_map(|(name, child)| {
                    Self::observed(child, &wanted.step(&Field::Name(name.clone())))
                })
                .collect();
        }
        if expr.as_opt::<Select>().is_some() {
            return Self::observed(expr.child(0), wanted);
        }
        if let Some(path) = expr.pure_field_path() {
            return wanted
                .iter()
                .map(|mask| {
                    let FieldMask::Exact(suffix) = mask else {
                        return FieldMask::All;
                    };
                    FieldMask::Exact(path.parts().iter().chain(suffix.parts()).cloned().collect())
                })
                .collect();
        }
        Self::referenced_field_masks(expr)
    }

    /// Keep the projection and its full output schema. Only the decoder can
    /// tell whether an unobserved field costs a separate read. A packed leaf
    /// already contains its siblings and can pass them through unchanged.
    pub(crate) fn element_inputs(
        spec: &UnnestSpec,
        path: &FieldPath,
        inputs: &[FieldMask],
    ) -> Vec<FieldMask> {
        let step = |masks| {
            path.parts()
                .iter()
                .fold(masks, |masks: Vec<FieldMask>, part| masks.step(part))
        };
        if !spec.output_fields.is_empty() {
            let wanted = spec
                .output_fields
                .iter()
                .cloned()
                .map(FieldMask::Exact)
                .collect::<Vec<_>>();
            let mut paths = Self::observed(&spec.projection, &wanted);
            paths.extend(
                spec.post_filter
                    .iter()
                    .flat_map(Self::referenced_field_masks),
            );
            let requested = step(paths);
            if !requested.is_empty() {
                return requested;
            }
        }
        // Even an unobserved slot of a whole-row projection must retain
        // the expanded element type in place of the original list.
        step(inputs.to_vec())
    }

    /// A list occupies one physical field. In the virtual row the same
    /// path names its element, so step through that path for element demand.
    pub fn split_unnest_masks(spec: &UnnestSpec) -> (UnnestMaskSplit, Vec<FieldMask>) {
        let lp = spec.list_path.parts();
        let elem_filter_masks = spec
            .element_filter
            .iter()
            .flat_map(Self::referenced_field_masks)
            .collect::<Vec<_>>();
        let mut expressions = spec.post_filter.iter().chain([&spec.projection]);
        let paths = expressions
            .clone()
            .flat_map(Self::referenced_field_masks)
            .collect::<Vec<_>>();
        let virtual_input = expressions
            .find_map(Self::find_root_in_expr)
            .map(|dt| paths.project_dtype(dt));
        let project_parent = paths.iter().any(|mask| match mask {
            FieldMask::All => !lp.is_empty(),
            FieldMask::Exact(p) | FieldMask::Prefix(p) => !p.parts().starts_with(lp),
        });
        let mut elem_total_masks = Self::element_inputs(spec, &spec.list_path, &paths);
        let project_element = !elem_total_masks.is_empty();
        for m in &elem_filter_masks {
            if !elem_total_masks.contains(m) {
                elem_total_masks.push(m.clone());
            }
        }
        if elem_total_masks.iter().any(FieldMask::matches_all) {
            elem_total_masks = vec![FieldMask::All];
        }
        (
            UnnestMaskSplit {
                virtual_input,
                elem_filter_masks,
                elem_total_masks,
                project_parent,
                project_element,
            },
            paths,
        )
    }
}

#[derive(Default)]
struct ReferencedFieldPaths {
    ordered: Vec<FieldPath>,
    seen: FxHashSet<Vec<Field>>,
}

impl ReferencedFieldPaths {
    fn insert_path(&mut self, path: FieldPath) {
        if self.seen.insert(path.parts().to_vec()) {
            self.ordered.push(path);
        }
    }

    fn finish(self) -> Vec<FieldPath> {
        // Keep prefix-minimal paths in deterministic first-seen AST order:
        // drop any path `p` when a strictly shorter prefix of `p` is also present.
        self.ordered
            .into_iter()
            .filter(|path| {
                let parts = path.parts();
                !(0..parts.len()).any(|end| self.seen.contains(&parts[..end]))
            })
            .collect()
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

        if let Some((field_name, _)) = field_step(node) {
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
pub fn rebind_bound_expr_to_dtype(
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
        let unbound_lambda = unbind_lambda(bound_lambda, bound_lambda.body())?;
        let rebound_sf = ListTransform.bind(ListTransformOptions::Lambda(unbound_lambda));
        return BoundExpression::try_new(rebound_sf, children);
    }

    BoundExpression::try_new(scalar_fn.clone(), children)
}

pub(crate) fn unbind_lambda(
    bound_lambda: &BoundLambda,
    body: &BoundExpression,
) -> VortexResult<Lambda> {
    let param_names = bound_lambda.params().names();
    let body = unbind_lambda_body(body, param_names.as_ref())?;
    Lambda::new(param_names.iter().cloned(), body)
}

fn unbind_lambda_body(expr: &BoundExpression, params: &[FieldName]) -> VortexResult<Expression> {
    if expr.is_root() {
        return Ok(Expression::Root);
    }
    if let Some((field_name, parent)) = field_step(expr)
        && parent.is_root()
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
        let inner_lambda = unbind_lambda(inner, inner.body())?;
        return Expression::try_new(
            ListTransform.bind(ListTransformOptions::Lambda(inner_lambda)),
            children,
        );
    }
    Expression::try_new(scalar_fn.clone(), children)
}
