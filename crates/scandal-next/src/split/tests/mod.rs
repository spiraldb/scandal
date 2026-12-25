//! A small in-memory interpreter. Compile each visited child once. Resolve
//! each demanded row by following only the edges named by the splitter.
mod random;

use scandal::compile::apply_bound_rebound;
use vortex_array::ExecutionCtx;
use crate::recipes::{Lookup, eval};
use vortex_array::builders::builder_with_capacity_in;
use vortex_array::dtype::{Nullability::{NonNullable, Nullable}, PType, StructFields};
use vortex_array::scalar::{Scalar, NumericOperator};
use vortex_buffer::BufferAllocatorRef;
use vortex_expr::{Lambda, and, binary, col, eq, gt, is_not_null, lit, not, not_eq, or, root, var};
use vortex_functions::expr::{case_when, in_list, is_null, list_length, list_transform};

use super::*;

struct Column {
    dtype: DType,
    flat: Vec<Scalar>,
    children: Vec<(Child, Column)>,
}

impl Column {
    fn leaf(dtype: DType, flat: Vec<Scalar>) -> Self { Self { dtype, flat, children: vec![] } }

    fn node(&self) -> Node<'_> {
        match self.children.first().map(|p| p.0) {
            None => Node::Leaf,
            Some(Child::Codes) => Node::Dict {
                codes: &self.children[0].1.dtype, values: &self.children[1].1.dtype,
                entries: self.children[1].1.flat.len() as u64,
            },
            Some(Child::Offsets) => Node::List {
                offsets: &self.children[0].1.dtype,
                sizes: self.children.iter().find(|c| c.0 == Child::Sizes).map(|c| &c.1.dtype),
            },
            Some(Child::Each) => Node::Concat,
            _ => Node::Struct,
        }
    }

    fn compile<'a>(&'a self, ids: &mut Expressions, e: &Expr) -> Run<'a> {
        let split = ids.split(self.node(), &self.dtype, e, &|_| true).unwrap();
        let parts = split.parts.iter().map(|part| {
            self.children.iter().filter(|(c, _)| c == &part.child)
                .map(|(_, col)| col.compile(ids, &part.expr)).collect()
        }).collect();
        Run { column: self, split, parts }
    }

    fn direct(&self, rows: &[usize], e: &Expr, ctx: &mut ExecutionCtx) -> VortexResult<Vec<Scalar>> {
        let mut out = builder_with_capacity_in(&self.dtype, rows.len(), BufferAllocatorRef::static_ref());
        for &row in rows { out.append_scalar(&self.flat[row])? }
        let result = apply_bound_rebound(out.finish(), e)?;
        (0..rows.len()).map(|i| result.execute_scalar(i, ctx)).collect()
    }
}

struct Run<'a> {
    column: &'a Column,
    split: Split,
    parts: Vec<Vec<Run<'a>>>,
}

impl Lookup for Run<'_> {
    fn split(&self) -> &Split { &self.split }

    fn part(&self, slot: Slot, mut row: usize, ctx: &mut ExecutionCtx) -> VortexResult<Scalar> {
        for child in &self.parts[slot] {
            if row < child.column.flat.len() { return child.at(row, ctx) }
            row -= child.column.flat.len();
        }
        panic!("missing child for {:?}", self.split.parts[slot]);
    }

}

impl Run<'_> {
    fn at(&self, row: usize, ctx: &mut ExecutionCtx) -> VortexResult<Scalar> {
        let expr = &self.split.residual;
        if self.split.inputs.is_empty() { return eval(expr, self.column.flat[row].clone(), ctx) }
        self.lazy(expr, row, ctx)
    }
}

#[test]
fn equal_after_rebinding_across_columns_and_consumers() {
    let dt = DType::Primitive(PType::I32, NonNullable);
    let table = DType::Struct(StructFields::new(["x","y"].into(), vec![dt.clone(); 2]), NonNullable);
    let test = |name| gt(col(name), lit(1i32));
    let e = case_when(test("x"), not(or(test("y"), test("x"))), test("y")).bind(&table).unwrap();
    let mut ids = Expressions::default();
    let split = ids.split(Node::Struct, &table, &e, &|_| true).unwrap();
    assert_eq!(split.inputs.len(), 4);
    let [x, y] = &split.parts[..] else { panic!("{split:?}") };
    assert_eq!((x.child, y.child), (Child::Field(0), Child::Field(1)));
    assert_eq!(x.id, y.id);
    let codes = DType::Primitive(PType::U32, Nullable);
    let node = Node::Dict { codes: &codes, values: &dt, entries: 4 };
    let again = gt(root(), lit(1i32)).bind(&dt.as_nullable()).unwrap();
    let other = ids.split(node, &dt.as_nullable(), &again, &|_| true).unwrap();
    let [_, entries] = &other.parts[..] else { panic!() };
    assert_eq!(entries.child.domain(), Domain::Entries);
    assert_eq!(entries.id, x.id);
    assert_ne!(entries.id, ids.intern(&gt(root(), lit(2i32)).bind(&dt).unwrap()));
    assert_ne!(entries.id, ids.intern(&again));
}

#[test]
fn volatile_call_rejected_before_gather_and_inside_lambda() {
    let dt = DType::Primitive(PType::I32, Nullable);
    let node = Node::Dict { codes: &DType::Primitive(PType::U32, NonNullable), values: &dt, entries: 5 };
    let mut ids = Expressions::default();
    let pure = |f: &ScalarFnRef| !f.is::<Not>();
    let e = not(gt(root(), lit(1i32))).bind(&dt).unwrap();
    for node in [node, Node::Leaf, Node::Concat] {
        assert!(ids.split(node, &dt, &e, &pure).is_err());
    }
    let list = DType::List(dt.into(), Nullable);
    let lambda = Lambda::new(["v"], not(is_null(var("v")))).unwrap();
    let e = in_list(lit(true), list_transform(root(), lambda)).bind(&list).unwrap();
    let node = Node::List { offsets: &DType::Primitive(PType::U64, NonNullable), sizes: None };
    assert!(ids.split(node, &list, &e, &pure).is_err());
    assert!(ids.0.is_empty());
}

#[test]
fn list_demands_do_not_expand_to_unreferenced_children() {
    let list = DType::List(DType::Bool(Nullable).into(), Nullable);
    let node = Node::List { offsets: &DType::Primitive(PType::U64, NonNullable), sizes: None };
    let mut ids = Expressions::default();
    let split = |ids: &mut Expressions, expr: vortex_expr::Expression| {
        ids.split(node, &list, &expr.bind(&list).unwrap(), &|_| true).unwrap()
    };
    let nulls = split(&mut ids, is_null(root()));
    assert!(matches!(&nulls.parts[..], [Part { child: Child::Validity, .. }]));
    let len = split(&mut ids, list_length(root()));
    assert!(matches!(&len.parts[..], [Part { child: Child::Validity, .. }, Part { child: Child::Offsets, .. }]));
    let both = split(&mut ids, or(in_list(lit(true), root()), not(in_list(lit(false), root()))));
    assert_eq!(both.parts.len(), 3);
    assert!(matches!(&both.inputs[..], [
        Input::List { reduce: Some(Reduction::Any), elements: a, .. },
        Input::List { reduce: Some(Reduction::All), elements: b, .. }
    ] if a == b));
}

#[test]
fn review_volatile_before_conjuncts() {
    let dt = DType::Bool(NonNullable);
    let call = not(root());
    let expr = and(call.clone(), call).bind(&dt).unwrap();
    let pure = |f: &ScalarFnRef| !f.is::<Not>();
    assert!(Expressions::conjuncts(Some(&expr), None, &pure).is_err());
    assert!(Expressions::conjuncts(None, Some(&expr), &pure).is_err());
    let (terms, required) = Expressions::conjuncts(Some(&expr), None, &|_| true).unwrap();
    assert_eq!((terms.len(), required), (1, 1));

}

#[test]
fn review_sized_list_length() {
    let dt = DType::List(DType::Bool(NonNullable).into(), NonNullable);
    let offsets = Column::leaf(DType::Primitive(PType::U64, NonNullable), vec![0u64.into(), 4u64.into()]);
    let sizes = Column::leaf(DType::Primitive(PType::U32, NonNullable), vec![2u32.into(), 1u32.into()]);
    let elements = Column::leaf(DType::Bool(NonNullable), [false, false, true, true, true].map(Scalar::from).into());
    let list = Column { dtype: dt.clone(), flat: vec![], children: vec![
        (Child::Offsets, offsets), (Child::Elements, elements), (Child::Sizes, sizes),
    ] };
    // Views [0..2, 4..5] have a gap between them.
    let run = list.compile(&mut Expressions::default(), &list_length(root()).bind(&dt).unwrap());
    let mut ctx = ExecutionCtx::new(scandal::session::new_scan_session());
    assert_eq!(run.at(0, &mut ctx).unwrap(), 2u64.into());
    assert_eq!(run.at(1, &mut ctx).unwrap(), 1u64.into());
    assert!(matches!(&run.split.parts[..], [Part { child: Child::Sizes, .. }]));
    let any = in_list(lit(true), root()).bind(&dt).unwrap();
    let run = list.compile(&mut Expressions::default(), &any);
    assert_eq!(run.at(0, &mut ctx).unwrap(), false.into());
    assert_eq!(run.at(1, &mut ctx).unwrap(), true.into());
}
