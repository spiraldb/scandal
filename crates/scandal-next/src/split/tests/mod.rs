//! A small in-memory interpreter. Compile each visited child once. Resolve
//! each demanded row by following only the edges named by the splitter.
mod random;

use scandal::compile::apply_bound_rebound;
use vortex_array::ExecutionCtx;
use vortex_array::arrays::ConstantArray;
use vortex_array::builders::builder_with_capacity_in;
use vortex_array::dtype::{Nullability::{NonNullable, Nullable}, PType, StructFields};
use vortex_array::scalar::{Scalar, NumericOperator};
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_array::scalar_fn::builtin::operators::BooleanOperator;
use vortex_array::IntoArray;
use vortex_buffer::BufferAllocatorRef;
use vortex_expr::{Lambda, and, binary, col, eq, gt, is_not_null, lit, not, not_eq, or, root, var};
use vortex_functions::expr::{case_when, in_list, is_null, list_length, list_transform};

use super::*;

fn eval(e: &Expr, input: Scalar, ctx: &mut ExecutionCtx) -> VortexResult<Scalar> {
    apply_bound_rebound(ConstantArray::new(input, 1).into_array(), e)?.execute_scalar(0, ctx)
}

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
            Some(Child::Offsets) => Node::List { offsets: &self.children[0].1.dtype },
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

impl Run<'_> {
    fn part(&self, slot: Slot, mut row: usize, ctx: &mut ExecutionCtx) -> VortexResult<Scalar> {
        for child in &self.parts[slot] {
            if row < child.column.flat.len() { return child.at(row, ctx) }
            row -= child.column.flat.len();
        }
        panic!("missing child for {:?}", self.split.parts[slot]);
    }

    fn input(&self, index: usize, row: usize, ctx: &mut ExecutionCtx) -> VortexResult<Scalar> {
        let dtype = self.split.scope.as_struct_fields().field_by_index(index).unwrap();
        let null = || Scalar::null(self.column.dtype.clone());
        let valid = |slot: Option<usize>, ctx: &mut ExecutionCtx| -> VortexResult<bool> {
            Ok(match slot {
                Some(i) => self.part(i, row, ctx)?.as_bool().value().unwrap(),
                None => true,
            })
        };
        let offset = |slot, i, ctx: &mut ExecutionCtx| -> VortexResult<usize> {
            Ok(self.part(slot, i, ctx)?.as_primitive().as_::<u64>().unwrap() as usize)
        };
        let value = match &self.split.inputs[index] {
            Input::Direct(i) => self.part(*i, row, ctx)?,
            Input::Validity { valid: v, negate } => Scalar::from(valid(*v, ctx)? ^ negate),
            Input::Mask { valid: v, field, on_null } => if valid(Some(*v), ctx)? {
                self.part(*field, row, ctx)?
            } else { eval(on_null, null(), ctx)? },
            Input::Gather { codes, values, on_null } => {
                let code = self.part(*codes, row, ctx)?;
                if code.is_null() { eval(on_null.as_ref().unwrap(), null(), ctx)? }
                else { self.part(*values, code.as_primitive().as_::<u32>().unwrap() as usize, ctx)? }
            }
            Input::Struct { valid: v, fields } => if valid(*v, ctx)? {
                Scalar::struct_(dtype.clone(), fields.iter().map(|i| self.part(*i, row, ctx)).collect::<VortexResult<Vec<_>>>()?)
            } else { null() },
            Input::Length { valid: v, offsets } => if valid(*v, ctx)? {
                Scalar::from((offset(*offsets, row + 1, ctx)? - offset(*offsets, row, ctx)?) as u64)
            } else { Scalar::null(dtype.clone()) },
            Input::List { valid: v, offsets, elements, reduce } => {
                if !valid(*v, ctx)? { return Ok(Scalar::null(dtype)) }
                let span = offset(*offsets, row, ctx)?..offset(*offsets, row + 1, ctx)?;
                let items = span.map(|i| self.part(*elements, i, ctx)).collect::<VortexResult<Vec<_>>>()?;
                if let Some(r) = reduce {
                    let witness = *r == Reduction::Any;
                    if items.iter().any(|x| x.as_bool().value() == Some(witness)) { Scalar::from(witness) }
                    else if items.iter().any(Scalar::is_null) { Scalar::null(dtype.clone()) }
                    else { Scalar::from(!witness) }
                } else {
                    let DType::List(dt, n) = &dtype else { panic!() };
                    Scalar::list(dt.clone(), items, *n)
                }
            }
        };
        value.cast(&dtype)
    }

    fn at(&self, row: usize, ctx: &mut ExecutionCtx) -> VortexResult<Scalar> {
        let split = &self.split;
        if split.inputs.is_empty() { return eval(&split.residual, self.column.flat[row].clone(), ctx) }
        if split.parts.iter().any(|p| p.fallible) {
            return self.lazy(&split.residual, row, ctx);
        }
        let results = (0..split.inputs.len()).map(|i| self.input(i, row, ctx)).collect::<VortexResult<Vec<_>>>()?;
        eval(&split.residual, Scalar::struct_(split.scope.clone(), results), ctx)
    }

    fn lazy(&self, e: &Expr, row: usize, ctx: &mut ExecutionCtx) -> VortexResult<Scalar> {
        let get = |i, ctx: &mut ExecutionCtx| self.lazy(e.child(i), row, ctx);
        if let Some(name) = e.as_opt::<GetItem>() && e.child(0).is_root() {
            return self.input(self.split.scope.as_struct_fields().find(name).unwrap(), row, ctx)
        }
        if let Some(op) = e.as_opt::<Boolean>() {
            let lhs = get(0, ctx)?;
            if lhs.as_bool().value() == Some(*op == BooleanOperator::Or) { return lhs.cast(e.dtype()) }
        }
        if let Some(options) = e.as_opt::<CaseWhen>() {
            for i in 0..options.num_when_then_pairs as usize {
                if get(2 * i, ctx)?.as_bool().value() == Some(true) { return get(2 * i + 1, ctx)?.cast(e.dtype()) }
            }
            if options.has_else { return get(e.children().len() - 1, ctx)?.cast(e.dtype()) }
            return Ok(Scalar::null(e.dtype().clone()))
        }
        let args = (0..e.children().len()).map(|i| get(i, ctx).map(Expr::literal)).collect::<VortexResult<Vec<_>>>()?;
        eval(&e.clone().with_children(args)?, Scalar::from(true), ctx)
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
fn volatile_call_stays_above_gather_and_inside_lambda() {
    let dt = DType::Primitive(PType::I32, Nullable);
    let node = Node::Dict { codes: &DType::Primitive(PType::U32, NonNullable), values: &dt, entries: 5 };
    let mut ids = Expressions::default();
    let pure = |f: &ScalarFnRef| !f.is::<Not>();
    let e = not(gt(root(), lit(1i32))).bind(&dt).unwrap();
    let split = ids.split(node, &dt, &e, &pure).unwrap();
    assert!(split.residual.is::<Not>());
    assert_eq!(&split.parts[1].expr, e.child(0));
    let list = DType::List(dt.into(), Nullable);
    let lambda = Lambda::new(["v"], not(is_null(var("v")))).unwrap();
    let e = in_list(lit(true), list_transform(root(), lambda)).bind(&list).unwrap();
    let split = ids.split(Node::List { offsets: &DType::Primitive(PType::U64, NonNullable) }, &list, &e, &pure).unwrap();
    assert!(split.residual.child(1).is::<ListTransform>());
    assert!(split.parts.iter().all(|p| p.expr.is_root()));
}

#[test]
fn list_demands_do_not_expand_to_unreferenced_children() {
    let list = DType::List(DType::Bool(Nullable).into(), Nullable);
    let node = Node::List { offsets: &DType::Primitive(PType::U64, NonNullable) };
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
