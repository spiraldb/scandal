//! Split one bound expression at one known node. Repeat for its parts as children
//! become known. Use the same Expressions for all conjuncts and outputs of a query.
use rustc_hash::FxHashMap;
use scandal::compile::{DictPushdownCompiler, ScanProgram};
use vortex_array::dtype::{DType, FieldName, Nullability};
use vortex_array::expr::{BoundExpression as Expr, ExactBoundExpr};
use vortex_array::scalar_fn::ScalarFnRef;
use vortex_array::scalar_fn::builtin::boolean::Boolean;
use vortex_array::scalar_fn::builtin::is_not_null::IsNotNull;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::scalar_fn::builtin::not::Not;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_expr::analysis::{direct_bound_annotations, label_bound_tree};
use vortex_expr::transform::partition_bound_annotations;
use vortex_expr::traversal::{NodeExt, Transformed, TraversalOrder};
use vortex_functions::case_when::CaseWhen;
use vortex_functions::is_null::IsNull;
use vortex_functions::list_contains::{InList,ListContains};
use vortex_expr::{compare_with_mode,lit,not,root};
use vortex_array::scalar_fn::builtin::operators::CompareOperator;
use vortex_functions::list_length::ListLength;
use vortex_functions::list_transform::{ListTransform, ListTransformOptions};

use crate::plan::{ColumnPlan, Plan, Shape};

#[cfg(test)]
mod tests;

/// Structural Hash and Eq include bound types, literals and function options.
/// ExactBoundExpr is used only for temporary labels within a single tree.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct ExprId(pub usize);

#[derive(Default,Clone)]
pub struct Expressions(std::sync::Arc<FxHashMap<Expr, ExprId>>);

#[derive(Clone, Copy, Debug)]
pub struct Price {
    pub entries: u64,
    pub selected_rows_to_come: u64,
    pub bytes_per_entry: u64,
}

/// Only information available without entering a child. Struct and List
/// validity is present exactly when the logical type is nullable.
#[derive(Clone, Copy, Debug)]
pub enum Node<'a> {
    Struct,
    Dict { codes: &'a DType, values: &'a DType, entries: u64 },
    List { offsets: &'a DType, sizes: Option<&'a DType> },
    Concat,
    Leaf,
}

impl<'a, const R: bool> From<&'a Plan<R>> for Node<'a> {
    fn from(plan: &'a Plan<R>) -> Self {
        match plan.shape() {
            Shape::Dict { codes, values } => Self::Dict {
                codes: codes.dtype(), values: values.dtype(), entries: values.rows(),
            },
            Shape::Struct { .. } => Self::Struct,
            Shape::Validity { child,.. } => child.as_ref().into(),
            Shape::Deletes { child,.. } => child.as_ref().into(),
            Shape::List { offsets, sizes, .. } => Self::list(offsets, sizes.as_deref()),
            Shape::Concat { .. } => Self::Concat,
            Shape::Leaf(_) | Shape::Packed(_) | Shape::Unopened(_) => Self::Leaf,
        }
    }
}

impl<'a> Node<'a> {
    /// Shape::List can forward its mapping plans without visiting elements.
    pub fn list(offsets: &'a ColumnPlan, sizes: Option<&'a ColumnPlan>) -> Self {
        Self::List { offsets: offsets.dtype(), sizes: sizes.map(ColumnPlan::dtype) }
    }

    /// Deferred cardinality must be resolved before pricing.
    pub fn price(self, selected_rows_to_come: u64, bytes_per_entry: u64) -> Option<Price> {
        let Self::Dict { entries, .. } = self else { return None };
        (entries != u64::MAX).then_some(Price { entries, selected_rows_to_come, bytes_per_entry })
    }
}

/// Rows are relative to this node (possibly itself below a domain change).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum Child {
    Field(usize), Validity, Codes, Values, Offsets, Elements, Sizes,
    /// Reuse this template on each intersecting child in order, translating row coordinates.
    Each,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Domain { Rows, Entries, Elements }

impl Child {
    pub fn domain(self) -> Domain {
        match self {
            Self::Values => Domain::Entries,
            Self::Elements => Domain::Elements,
            _ => Domain::Rows,
        }
    }
}

#[derive(Clone,Debug)]
pub struct Part {
    pub child: Child,
    pub id: ExprId,
    pub expr: Expr,
}

pub type Slot = usize;

/// One field of the residual's input, in parent coordinates. Slots index parts.
/// For a missing code or invalid parent evaluate on_null over one typed
/// null *only if demanded*. Valid codes selecting null entries use the same
/// logical input. Widen results back to the field's declared nullability.
#[derive(Clone,Debug)]
pub enum Input {
    Direct(Slot),
    Gather { codes: Slot, values: Slot, on_null: Option<Expr> },
    Mask { valid: Slot, field: Slot, on_null: Expr },
    Struct { valid: Option<Slot>, fields: Vec<Slot> },
    Validity { valid: Option<Slot>, negate: bool },
    /// Read sizes alone for views, both offset boundaries otherwise.
    Length { valid: Option<Slot>, source: Slot },
    List { valid: Option<Slot>, offsets: Slot, sizes: Option<Slot>, elements: Slot, reduce: Option<Reduction> },
}

/// Kleene OR / AND. Empty identities are false / true. Null lists yield null.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Reduction { Any, All }

impl Reduction {
    pub(crate) fn finish(self, witness: bool, unknown: bool) -> Option<bool> {
        match (witness, unknown) {
            (true, _) => Some(self == Self::Any),
            (_, true) => None,
            _ => Some(self == Self::All),
        }
    }
}

/// With no inputs the residual runs on the original node (leaf or constant).
/// Otherwise resolve its field references lazily, in written order. In
/// particular CASE only demands its chosen branch, AND skips false and OR
/// skips true. A repeated reference shares a part, not its demand mask.
#[derive(Clone,Debug)]
pub struct Split {
    pub parts: Vec<Part>,
    pub inputs: Vec<Input>,
    pub scope: DType,
    pub residual: Expr,
}

impl Split {
    pub(crate) fn leaf(dtype:&DType, expr:&Expr) -> Self {
        Self { parts:vec![], inputs:vec![], scope:dtype.clone(), residual:expr.clone() }
    }
}

impl Expressions {
    pub(crate) fn same_ids(&self, other:&Self) -> bool {
        std::sync::Arc::ptr_eq(&self.0,&other.0)
    }

    pub(crate) fn intern(&mut self, expr: &Expr) -> ExprId {
        #[cfg(any(test, feature = "planner-work"))]
        crate::lattice::work::count(|t| t.interns += 1);
        if let Some(id) = self.0.get(expr) { return *id }
        let next = ExprId(self.0.len());
        std::sync::Arc::make_mut(&mut self.0).insert(expr.clone(),next);
        next
    }

    // One bound demand serves discovery and lowering. Rewriting a
    // direct probe stops at its input, even for Boolean columns.
    pub(crate) fn flags(&mut self,expr:&Expr) -> VortexResult<Option<Part>> {
        let mut values = false;
        let mut probe = false;
        let flags = DType::Bool(Nullability::NonNullable);
        let expr = expr.clone().transform_down(|e| {
            if let Some(negate) = validity(&e) {
                probe = true;
                let test = if negate { not(root()) } else { root() };
                return Ok(Transformed { value:test.bind(&flags)?,order:TraversalOrder::Skip,changed:true })
            }
            values |= e.is_root();
            Ok(Transformed::no(e))
        })?.into_inner();
        Ok((probe && !values).then(|| Part { child:Child::Validity,id:self.intern(&expr),expr }))
    }

    /// Check the original trees before interval fusion or duplicate elimination.
    /// Hosts retain rejected expressions, including all their occurrences.
    pub fn conjuncts(required: Option<&Expr>, advisory: Option<&Expr>,
                     pure: &dyn Fn(&ScalarFnRef) -> bool) -> VortexResult<(Vec<Expr>, usize)> {
        for e in required.into_iter().chain(advisory) { check_pure(e, pure)? }
        Ok(ScanProgram::split_conjuncts(required, advisory))
    }

    /// Supply the host's deterministic row-local function test for every input,
    /// including outputs. Use conjuncts above for filter preprocessing.
    pub fn split(&mut self, node: Node<'_>, dtype: &DType, expr: &Expr,
                 pure: &dyn Fn(&ScalarFnRef) -> bool) -> VortexResult<Split> {
        #[cfg(any(test, feature = "planner-work"))]
        crate::lattice::work::count(|t| t.splits += 1);
        check_pure(expr, pure)?;
        vortex_ensure!(expr.is_root_bound_to(dtype), "wrong input type for {expr}");
        let compatible = match node {
            Node::Struct => dtype.is_struct(),
            Node::Dict { codes, values, .. } =>
                codes.is_int() && values.union_nullability(codes.nullability()) == *dtype,
            Node::List { offsets, sizes } => offsets.is_int() && sizes.is_none_or(DType::is_int)
                && matches!(dtype, DType::List(..)),
            Node::Concat | Node::Leaf => true,
        };
        vortex_ensure!(compatible, "incompatible node {node:?} for {dtype}");
        let mut split = Split::leaf(dtype,expr);
        if matches!(node, Node::Leaf) { return Ok(split) }

        let labels = label_bound_tree(expr, |e| {
            // Keep guards visible to the caller whenever a branch can fail.
            let guard = e.is::<Boolean>() || e.is::<CaseWhen>();
            (e.is_root(), !guard || DictPushdownCompiler::is_infallible_expr(e))
        }, |(root, safe), &(r, s)| (root || r, safe && s));
        // Give Vortex one partition of all maximal cuts. Its pack order
        // defines our input schema, independently of part interning.
        let annotations = direct_bound_annotations(expr, |e| {
            let (root, movable) = labels[&ExactBoundExpr(e.clone())];
            let cut = root && movable && match node {
                Node::Struct => e.is_root() || validity(e).is_some()
                    || DictPushdownCompiler::rewrite_single_column(e).is_some(),
                Node::List { .. } => e.is_root() || validity(e).is_some()
                    || length(e) || contains(e) || transform(e).is_some() || reduction(e).is_some(),
                _ => true,
            };
            if cut { vec![FieldName::from("p")] } else { vec![] }
        });
        if annotations.is_empty() { return Ok(split) }
        let partition = partition_bound_annotations(expr.clone(), annotations)?;
        let packed = &partition.partitions[0];
        split.scope = packed.dtype().clone();
        split.residual = DictPushdownCompiler::rewrite_single_column(&partition.root)
            .ok_or_else(|| vortex_err!("invalid residual {}", partition.root))?.1;
        let mut builder = Builder { ids: self, parts: &mut split.parts, slots: FxHashMap::default() };
        for e in packed.children() {
            split.inputs.push(builder.input(node, dtype, e)?);
        }
        Ok(split)
    }
}

struct Builder<'a> {
    ids: &'a mut Expressions,
    parts: &'a mut Vec<Part>,
    slots: FxHashMap<(Child, ExprId), Slot>,
}

impl Builder<'_> {
    fn part(&mut self, child: Child, expr: Expr) -> Slot {
        let id = self.ids.intern(&expr);
        *self.slots.entry((child, id)).or_insert_with(|| {
            let slot = self.parts.len();
            self.parts.push(Part { child, id, expr });
            slot
        })
    }

    fn input(&mut self, node: Node<'_>, dtype: &DType, e: &Expr) -> VortexResult<Input> {
        if let Node::Dict { codes, values, .. } = node {
            let bound = if dtype == values { e.clone() } else {
                e.clone().transform_down(|n| Ok(if n.is_root() {
                    Transformed::yes(Expr::new_root(values.clone()))
                } else { Transformed::no(n) }))?.into_inner()
            };
            return Ok(Input::Gather {
                codes: self.part(Child::Codes, Expr::new_root(codes.clone())),
                values: self.part(Child::Values, bound),
                on_null: codes.is_nullable().then(|| e.clone()),
            });
        }
        if matches!(node, Node::Concat) {
            return Ok(Input::Direct(self.part(Child::Each, e.clone())))
        }
        let valid = dtype.is_nullable().then(|| {
            self.part(Child::Validity, Expr::new_root(DType::Bool(Nullability::NonNullable)))
        });
        if let Some(negate) = validity(e) { return Ok(Input::Validity { valid, negate }) }
        if let Node::List { offsets, sizes } = node {
            let sizes = sizes.map(|dt| self.part(Child::Sizes, Expr::new_root(dt.clone())));
            if length(e) && let Some(source) = sizes { return Ok(Input::Length { valid, source }) }
            let offsets = self.part(Child::Offsets, Expr::new_root(offsets.clone()));
            if length(e) { return Ok(Input::Length { valid, source: offsets }) }
            let DType::List(element, _) = dtype else { return Err(vortex_err!("expected list")) };
            if contains(e) {
                let (mode,index) = match e.as_opt::<InList>() {
                    Some(mode) => (*mode,0),
                    None => (*e.as_opt::<ListContains>().unwrap(),1),
                };
                let needle = e.child(index).as_opt::<Literal>().unwrap().clone();
                let equal = compare_with_mode(CompareOperator::Eq,mode,root(),lit(needle));
                // LIST_CONTAINS ignores null elements. SQL IN retains UNKNOWN.
                let test = if index == 1 && element.is_nullable() {
                    vortex_functions::expr::case_when(vortex_functions::expr::is_null(root()),lit(false),equal)
                } else { equal };
                let elements = self.part(Child::Elements,test.bind(element)?);
                return Ok(Input::List { valid, offsets, sizes, elements, reduce: Some(Reduction::Any) })
            }
            let reduction = reduction(e);
            let source = reduction.map_or(e, |(_, source)| source);
            let expression = match transform(source) {
                Some(b) => DictPushdownCompiler::rewrite_single_column(b)
                    .map_or_else(|| b.clone(), |(_, expr)| expr),
                None => Expr::new_root(element.as_ref().clone()),
            };
            vortex_ensure!(expression.is_root_bound_to(element), "invalid element binding");
            let elements = self.part(Child::Elements, expression);
            return Ok(Input::List { valid, offsets, sizes, elements, reduce: reduction.map(|(r, _)| r) })
        }
        if e.is_root() {
            let fields = dtype.as_struct_fields().fields().enumerate()
                .map(|(i, dt)| self.part(Child::Field(i), Expr::new_root(dt))).collect();
            return Ok(Input::Struct { valid, fields })
        }
        let (ordinal, bound) = DictPushdownCompiler::rewrite_single_column(e)
            .ok_or_else(|| vortex_err!("expected field"))?;
        let field = self.part(Child::Field(ordinal.0), bound);
        Ok(match valid {
            Some(valid) => Input::Mask { valid, field, on_null: e.clone() },
            None => Input::Direct(field),
        })
    }
}

fn validity(e: &Expr) -> Option<bool> {
    ((e.is::<IsNull>() || e.is::<IsNotNull>()) && e.child(0).is_root()).then(|| e.is::<IsNull>())
}

fn contains(e:&Expr) -> bool {
    let literal = |v:&Expr| v.as_opt::<Literal>().is_some_and(|v| !v.is_null());
    e.is::<ListContains>() && e.child(0).is_root() && literal(e.child(1))
        || e.is::<InList>() && e.child(1).is_root() && literal(e.child(0)) && reduction(e).is_none()
}

fn length(e: &Expr) -> bool { e.is::<ListLength>() && e.child(0).is_root() }

fn body(e: &Expr) -> Option<&Expr> {
    match e.as_opt::<ListTransform>()? {
        ListTransformOptions::Bound(lambda) => Some(lambda.body()),
        _ => None,
    }
}

fn transform(e: &Expr) -> Option<&Expr> {
    body(e).filter(|_| e.child(0).is_root())
}

fn check_pure(e: &Expr, pure: &dyn Fn(&ScalarFnRef) -> bool) -> VortexResult<()> {
    if let Some(f) = e.as_scalar() {
        vortex_ensure!(f.id().as_ref() != "vortex.row_idx" && pure(f),
            "host must evaluate volatile or row-dependent function {}", f.id());
    }
    for child in e.children().iter().chain(body(e)) { check_pure(child, pure)? }
    Ok(())
}

fn reduction(e: &Expr) -> Option<(Reduction, &Expr)> {
    let negated = e.is::<Not>();
    let test = if negated { e.child(0) } else { e };
    if !test.is::<InList>() { return None }
    let needle = test.child(0).as_opt::<Literal>()?.as_bool_opt()?.value()?;
    let list = test.child(1);
    if needle == negated || !(list.is_root() || transform(list).is_some()) { return None }
    Some((if negated { Reduction::All } else { Reduction::Any }, list))
}
