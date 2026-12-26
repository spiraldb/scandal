//! Resolve a split in parent coordinates. Keep complete tables encoded.
//! Sparse ranges and entry errors need a demand-sensitive lookup.
use super::*;
use std::sync::Arc;
use scandal_next_list::Mapping;
use scandal::compile::DictPushdownCompiler;
use crate::split::{Child, Input, Reduction, Split};
use vortex_array::arrays::{Chunked, ConstantArray, StructArray};
use vortex_array::arrays::chunked::ChunkedArrayExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::builders::builder_with_capacity_in;
use vortex_array::dtype::DType;
use vortex_array::scalar_fn::builtin::boolean::Boolean;
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_array::scalar_fn::builtin::operators::BooleanOperator;
use vortex_array::validity::Validity;
use vortex_buffer::BufferAllocatorRef;
use vortex_functions::case_when::CaseWhen;

/// Inputs in split part order. Each values part consumes its declared number
/// of ascending entry ranges. Other parts take one packed array or an evaluated packed range starting at zero.
/// An unsplit expression takes the decoded root as its only input.
pub struct Residual {
    pub(crate) split: Split,
    widths: Vec<usize>,
    guarded: bool,
}

impl Residual {
    pub fn new(split: Split, widths: Vec<usize>) -> VortexResult<Self> {
        vortex_ensure!(widths.len() == split.parts.len(), "expected a width for every part");
        for (part, &width) in split.parts.iter().zip(&widths) {
            vortex_ensure!(part.child == Child::Values || width == 1, "expected one packed part");
        }
        // Vector boolean kernels may execute both operands before combining
        // them. Preserve demand order if an operand can raise an error.
        let expr = &split.residual;
        let guarded = !DictPushdownCompiler::is_infallible_expr(expr)
            && (expr.contains::<Boolean>()? || expr.contains::<CaseWhen>()?);
        Ok(Self { split, widths, guarded })
    }

    /// Work::Eval for one conjunct. Prior conjuncts constrain under at the frontier.
    pub fn conjunct(self, session: VortexSession) -> Recipe {
        Box::new(move |input| self.filter(input, &session))
    }

    pub(crate) fn filter(&self, input: Inputs<'_, Engine>, session: &VortexSession) -> VortexResult<Step> {
        let mut ctx = ExecutionCtx::new(session.clone());
        let rows = input.under;
        let hits = match self.gather(&input, &mut ctx)? {
            Some(mask) => mask,
            None => self.evaluate(input, &mut ctx)?.execute::<BoolArray>(&mut ctx)?
                .to_mask_fill_null_false(&mut ctx)?,
        };
        let passed = Rows::from(rows.as_set().try_intersect_by_rank(&hits)?);
        let bytes = size_of::<Rows>() + hits.len().div_ceil(8);
        Ok(Step::Ready(Value::new(passed), bytes))
    }

    fn gather(&self, input: &Inputs<'_, Engine>, ctx: &mut ExecutionCtx) -> VortexResult<Option<Mask>> {
        let [Input::Gather { codes, values, on_null }] = self.split.inputs.as_slice() else { return Ok(None) };
        let expr = &self.split.residual;
        if !expr.is::<GetItem>() || !expr.child(0).is_root() || self.widths[*values] != 1 {
            return Ok(None)
        }
        let Some(Table { rows, data: Data::Array(table) }) = input.values.get(*values)
            .copied().flatten().and_then(Value::downcast_ref::<Table>) else { return Ok(None) };
        if rows.start != 0 { return Ok(None) }
        let codes = array(input.values.get(*codes).copied().flatten())?;
        vortex_ensure!(codes.len() as u64 == input.under.count(), "wrong code length");
        let codes = checked_codes(codes.clone(), table.len(), ctx)?;
        let hits = table.clone().execute::<BoolArray>(ctx)?.to_mask_fill_null_false(ctx)?;
        Ok(Some(gather_hits(&codes, &hits, ctx, |ctx| {
            let e = on_null.as_ref().ok_or_else(|| vortex_err!("unexpected null code"))?;
            Ok(null_value(e, ctx)?.as_bool().value() == Some(true))
        })?))
    }

    /// Work::Emit for a bound Emit::Project, or an intermediate projected part.
    pub fn project(self, session: VortexSession) -> Recipe {
        Box::new(move |input| {
            let mut ctx = ExecutionCtx::new(session.clone());
            Ok(ready(self.evaluate(input, &mut ctx)?))
        })
    }

    pub(crate) fn shared_project(self:Arc<Self>, session:VortexSession) -> Recipe {
        Box::new(move |input| Ok(ready(self.evaluate(input,&mut ExecutionCtx::new(session.clone()))?)))
    }

    /// Keep errors in packed coordinates until the parent chooses a branch.
    pub(crate) fn packed(self, session:VortexSession) -> Recipe {
        Box::new(move |input| {
            let mut ctx = ExecutionCtx::new(session.clone());
            let len = usize::try_from(input.under.count())?;
            let batch = self.batch(&input,len)?;
            match self.run(&batch,len,&mut ctx) {
                Ok(array) => Ok(ready(array)),
                Err(_) => Ok(individual((0..len).map(|i| batch.lazy(&self.split.residual,i,&mut ctx)).collect())),
            }
        })
    }

    fn evaluate(&self, input: Inputs<'_, Engine>, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let len = usize::try_from(input.under.count())?;
        self.run(&self.batch(&input,len)?,len,ctx)
    }

    fn batch<'a>(&'a self, input:&Inputs<'a,Engine>, len:usize) -> VortexResult<Batch<'a>> {
        let mut rest = input.values;
        let mut parts = Vec::with_capacity(self.widths.len());
        if self.split.inputs.is_empty() {
            let [root] = input.values[..] else { return Err(vortex_err!("expected one root")) };
            let a = array(root)?;
            vortex_ensure!(a.len() == len, "wrong root length");
            parts.push(Part::Dense(a.clone()));
            rest = &[];
        }
        for (part, &width) in self.split.parts.iter().zip(&self.widths) {
            let (group, tail) = rest.split_at_checked(width).ok_or_else(|| vortex_err!("missing part"))?;
            rest = tail;
            parts.push(if part.child == Child::Values {
                Part::table(group)?
            } else if let Some(t) = group[0].and_then(Value::downcast_ref::<Table>) {
                vortex_ensure!(t.rows == (0..len as u64), "wrong packed range");
                Part::table(group)?
            } else {
                let a = array(group[0])?;
                vortex_ensure!(matches!(part.child, Child::Elements | Child::Offsets) || a.len() == len,
                    "wrong packed part length");
                Part::Dense(a.clone())
            });
        }
        vortex_ensure!(rest.is_empty(), "extra inputs");
        Ok(Batch { split: &self.split, parts })
    }

    fn run(&self, batch:&Batch<'_>, len:usize, ctx:&mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let expr = &self.split.residual;
        if len == 0 { return Ok(builder_with_capacity_in(expr.dtype(), 0, BufferAllocatorRef::static_ref()).finish()) }
        if !self.guarded {
            if self.split.inputs.is_empty() && let Part::Dense(a) = &batch.parts[0] {
                // Each chunk can answer from its own encoding. Together they would be decoded first.
                let mut chunks = vec![];
                leaves(a,&mut chunks);
                for a in &mut chunks { *a = execute_projected_array(apply_bound_rebound(a.clone(),expr)?,ctx)?; }
                return Ok(if chunks.len() == 1 { chunks.remove(0) }
                    else { ChunkedArray::try_new(chunks,expr.dtype().clone())?.into_array() })
            }
            if let Some(a) = batch.vector(len,ctx)? { return Ok(a) }
        }
        let mut out = builder_with_capacity_in(expr.dtype(), len, BufferAllocatorRef::static_ref());
        for i in 0..len {
            out.append_scalar(&batch.lazy(expr, i, ctx)?)?;
        }
        Ok(out.finish())
    }
}

/// An expression on decoded rows. A branch that a row does not take cannot fail it.
pub(crate) fn apply(rows:&ArrayRef, expr:&Expr, ctx:&mut ExecutionCtx) -> VortexResult<ArrayRef> {
    let whole = apply_bound_rebound(rows.clone(),expr).and_then(|a|execute_projected_array(a,ctx));
    if whole.is_ok() || !(expr.contains::<Boolean>()? || expr.contains::<CaseWhen>()?) { return whole }
    let split = Split::leaf(rows.dtype(),expr);
    let batch = Batch { split:&split,parts:vec![Part::Dense(rows.clone())] };
    let mut out = builder_with_capacity_in(expr.dtype(),rows.len(),BufferAllocatorRef::static_ref());
    for i in 0..rows.len() { out.append_scalar(&batch.lazy(expr,i,ctx)?)?; }
    Ok(out.finish())
}

fn leaves(a:&ArrayRef, out:&mut Vec<ArrayRef>) {
    let Some(chunks) = a.as_opt::<Chunked>() else { out.push(a.clone()); return };
    for chunk in chunks.iter_chunks() { leaves(chunk,out); }
}

fn individual(cells:Vec<VortexResult<Scalar>>) -> Step {
    let bytes = size_of_val(cells.as_slice());
    let rows = 0..cells.len() as u64;
    Step::Ready(Value::new(Table { rows,data:Data::Individual(cells) }),bytes)
}

pub(crate) fn concatenate(session:VortexSession,dtype:DType) -> Recipe {
    Box::new(move |input| {
        if input.values.iter().all(|v| v.and_then(Value::downcast_ref::<ArrayRef>).is_some()) {
            let chunks = input.values.iter().map(|v| array(*v).cloned()).collect::<VortexResult<Vec<_>>>()?;
            return Ok(ready(ChunkedArray::try_new(chunks,dtype.clone())?.into_array()))
        }
        let mut ctx = ExecutionCtx::new(session.clone());
        let mut cells = vec![];
        for v in input.values {
            if let Some(Table { data:Data::Individual(part),.. }) = v.and_then(Value::downcast_ref::<Table>) {
                cells.extend(part.iter().cloned());
            } else {
                let a = array(*v)?;
                cells.extend((0..a.len()).map(|i| a.execute_scalar(i,&mut ctx)));
            }
        }
        Ok(individual(cells))
    })
}

enum Part<'a> {
    Dense(ArrayRef),
    Sparse(Vec<&'a Table>),
}

impl<'a> Part<'a> {
    fn table(group: &[Option<&'a Value>]) -> VortexResult<Self> {
        let mut end = 0;
        let mut chunks = vec![];
        let mut tables = vec![];
        for value in group {
            let t = value.and_then(Value::downcast_ref::<Table>).ok_or_else(|| vortex_err!("expected entry range"))?;
            vortex_ensure!(t.rows.start >= end, "overlapping entry ranges");
            if t.rows.start == end && let Data::Array(a) = &t.data { chunks.push(a.clone()) }
            end = t.rows.end;
            tables.push(t);
        }
        if chunks.is_empty() || chunks.len() != group.len() { return Ok(Self::Sparse(tables)) }
        let dtype = chunks[0].dtype().clone();
        Ok(Self::Dense(if chunks.len() == 1 { chunks.remove(0) }
            else { ChunkedArray::try_new(chunks, dtype)?.into_array() }))
    }

    fn at(&self, i: usize, ctx: &mut ExecutionCtx) -> VortexResult<Scalar> {
        match self {
            Self::Dense(a) => {
                vortex_ensure!(i < a.len(), "index outside part");
                a.execute_scalar(i, ctx)
            }
            Self::Sparse(tables) => {
                let row = i as u64;
                let t = tables.get(tables.partition_point(|t| t.rows.end <= row))
                    .filter(|t| t.rows.contains(&row)).ok_or_else(|| vortex_err!("missing entry {row}"))?;
                let offset = (row - t.rows.start) as usize;
                match &t.data {
                    Data::Array(a) => a.execute_scalar(offset, ctx),
                    Data::Individual(cells) => cells[offset].clone(),
                }
            }
        }
    }
}

struct Batch<'a> {
    split: &'a Split,
    parts: Vec<Part<'a>>,
}

impl Batch<'_> {
    fn vector(&self, len: usize, ctx: &mut ExecutionCtx) -> VortexResult<Option<ArrayRef>> {
        let fields = self.split.scope.as_struct_fields();
        let mut arrays = vec![];
        for (input, dtype) in self.split.inputs.iter().zip(fields.fields()) {
            let a = match input {
                Input::Direct(i) => {
                    let Part::Dense(a) = &self.parts[*i] else { return Ok(None) };
                    a.clone()
                }
                Input::Gather { codes, values, on_null } => {
                    let (Part::Dense(c), Part::Dense(v)) = (&self.parts[*codes], &self.parts[*values])
                        else { return Ok(None) };
                    let c = checked_codes(c.clone(), v.len(), ctx)?;
                    if let Some(e) = on_null && !c.validity()?.execute_mask(len, ctx)?.all_true()
                        && !null_value(e, ctx).is_ok_and(|v| v.is_null()) { return Ok(None) }
                    if v.is_empty() { return Ok(None) }
                    DictArray::try_new(c, v.clone())?.into_array()
                }
                _ => return Ok(None),
            };
            if a.dtype() != &dtype { return Ok(None) }
            arrays.push(a);
        }
        let root = StructArray::try_new(fields.names().clone(), arrays, len, Validity::NonNullable)?.into_array();
        let out = execute_projected_array(apply_bound_rebound(root, &self.split.residual)?, ctx)?;
        // A packed projection may itself have been pushed into values. Hosts
        // take a struct of columns, so distribute its codes over the fields.
        if out.dtype().is_struct() && let Some(dict) = out.as_opt::<Dict>() {
            if out.dtype().is_nullable() {
                return Ok(Some(out.execute::<StructArray>(ctx)?.into_array()))
            }
            let table = dict.values().clone().execute::<StructArray>(ctx)?;
            let columns = (0..table.names().len()).map(|i| {
                Ok(DictArray::try_new(dict.codes().clone(), table.unmasked_field(i).clone())?.into_array())
            }).collect::<VortexResult<Vec<_>>>()?;
            return Ok(Some(StructArray::try_new(table.names().clone(), columns, len, Validity::NonNullable)?.into_array()))
        }
        Ok(Some(out))
    }

}

impl Lookup for Batch<'_> {
    fn split(&self) -> &Split { self.split }

    fn part(&self, slot: usize, row: usize, ctx: &mut ExecutionCtx) -> VortexResult<Scalar> {
        self.parts[slot].at(row, ctx)
    }

}

/// Packed recipe inputs and recursive test columns use identical demand rules.
pub(crate) trait Lookup {
    fn split(&self) -> &Split;
    fn part(&self, slot: usize, row: usize, ctx: &mut ExecutionCtx) -> VortexResult<Scalar>;

    fn input(&self, index: usize, row: usize, ctx: &mut ExecutionCtx) -> VortexResult<Scalar> {
        let dtype = self.split().scope.as_struct_fields().field_by_index(index).unwrap();
        let valid = |slot: Option<usize>, ctx: &mut ExecutionCtx| -> VortexResult<bool> {
            Ok(match slot {
                Some(i) => self.part(i, row, ctx)?.as_bool().value().ok_or_else(|| vortex_err!("null validity"))?,
                None => true,
            })
        };
        let offset = |slot, i, ctx: &mut ExecutionCtx| -> VortexResult<usize> {
            self.part(slot, i, ctx)?.as_primitive().as_opt::<usize>().flatten()
                .ok_or_else(|| vortex_err!("invalid list offset"))
        };
        // Standalone scalar recipes use the same checked boundary rules
        // as the planner's packed mapping.
        let range = |slot, sizes, ctx: &mut ExecutionCtx| -> VortexResult<_> {
            let start = offset(slot, row, ctx)?;
            let list = match sizes {
                Some(s) => Mapping::Views { offsets: &[start], sizes: &[offset(s, row, ctx)?] }.list(0, None, usize::MAX as u64),
                None => Mapping::Offsets(&[start, offset(slot, row + 1, ctx)?]).list(0, None, usize::MAX as u64),
            };
            Ok(list.map_err(|e| vortex_err!("invalid list range: {e:?}"))?.elements())
        };
        let value = match &self.split().inputs[index] {
            Input::Direct(i) => self.part(*i, row, ctx)?,
            Input::Validity { valid: v, negate } => Scalar::from(valid(*v, ctx)? ^ negate),
            Input::Mask { valid: v, field, on_null } => if valid(Some(*v), ctx)? {
                self.part(*field, row, ctx)?
            } else { null_value(on_null, ctx)? },
            Input::Gather { codes, values, on_null } => {
                let code = self.part(*codes, row, ctx)?;
                if code.is_null() { null_value(on_null.as_ref().ok_or_else(|| vortex_err!("unexpected null code"))?, ctx)? }
                else { self.part(*values, code.as_primitive().as_opt::<usize>().flatten().ok_or_else(|| vortex_err!("invalid code"))?, ctx)? }
            }
            Input::Struct { valid: v, fields } => if valid(*v, ctx)? {
                Scalar::struct_(dtype.clone(), fields.iter().map(|i| self.part(*i, row, ctx)).collect::<VortexResult<Vec<_>>>()?)
            } else { Scalar::null(dtype.clone()) },
            Input::Length { valid: v, source } => if valid(*v, ctx)? {
                if self.split().parts[*source].child == Child::Sizes {
                    Scalar::from(offset(*source, row, ctx)? as u64)
                } else {
                    let span = range(*source, None, ctx)?;
                    Scalar::from(span.end - span.start)
                }
            } else { Scalar::null(dtype.clone()) },
            Input::List { valid: v, offsets, sizes, elements, reduce } => {
                if !valid(*v, ctx)? { return Ok(Scalar::null(dtype)) }
                let items = range(*offsets, *sizes, ctx)?.map(|i| self.part(*elements, i as usize, ctx))
                    .collect::<VortexResult<Vec<_>>>()?;
                if let Some(r) = reduce {
                    let hit = items.iter().any(|x| x.as_bool().value() == Some(*r == Reduction::Any));
                    r.finish(hit, items.iter().any(Scalar::is_null)).map_or_else(|| Scalar::null(dtype.clone()), Scalar::from)
                } else {
                    let DType::List(dt, n) = &dtype else { return Err(vortex_err!("expected list")) };
                    Scalar::list(dt.clone(), items, *n)
                }
            }
        };
        value.cast(&dtype)
    }

    fn lazy(&self, e: &Expr, row: usize, ctx: &mut ExecutionCtx) -> VortexResult<Scalar> {
        let get = |i, ctx: &mut ExecutionCtx| self.lazy(e.child(i), row, ctx);
        if self.split().inputs.is_empty() && e.is_root() { return self.part(0, row, ctx) }
        if !self.split().inputs.is_empty() && let Some(name) = e.as_opt::<GetItem>() && e.child(0).is_root() {
            return self.input(self.split().scope.as_struct_fields().find(name).unwrap(), row, ctx)
        }
        if let Some(op) = e.as_opt::<Boolean>() {
            let lhs = get(0, ctx)?;
            let stop = *op == BooleanOperator::Or;
            if lhs.as_bool().value() == Some(stop) { return lhs.cast(e.dtype()) }
            let rhs = get(1, ctx)?;
            return if lhs.is_null() && rhs.as_bool().value() != Some(stop) {
                Ok(Scalar::null(e.dtype().clone()))
            } else {
                rhs.cast(e.dtype())
            }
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

fn root_type(e: &Expr) -> Option<&DType> {
    if e.is_root() { Some(e.dtype()) } else { e.children().iter().find_map(root_type) }
}

fn null_value(e: &Expr, ctx: &mut ExecutionCtx) -> VortexResult<Scalar> {
    let dtype = root_type(e).ok_or_else(|| vortex_err!("missing null input type"))?;
    eval(e, Scalar::null(dtype.clone()), ctx)
}

pub(crate) fn eval(e: &Expr, input: Scalar, ctx: &mut ExecutionCtx) -> VortexResult<Scalar> {
    apply_bound_rebound(ConstantArray::new(input, 1).into_array(), e)?.execute_scalar(0, ctx)
}
