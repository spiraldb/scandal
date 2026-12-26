//! A list maps a proved selection to another domain. The mapping is itself
//! keyed work. Only its result can authorize an element decode.
use super::*;
use super::slots::{Layout,array_step};
use crate::split::{Child,Expressions,Input,Part,Reduction};
use scandal_next_core::seam::{Inputs,Step,ExprId};
use scandal_next_list::{Mapping,Resolved,boundaries};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::{ArrayRef,IntoArray};
use vortex_array::arrays::{ListArray,PrimitiveArray};
use vortex_array::builders::builder_with_capacity_in;
use vortex_array::dtype::{DType,PType,Nullability::NonNullable};
use vortex_array::validity::Validity;
use vortex_buffer::BufferAllocatorRef;

mod predicate;
pub(super) use predicate::Walk;
mod expand;

type Elements = Resolved<'static,u64>;

// A column expression and the results derived from it can occupy
// the same node and selection. As at the root, reserve low expression
// bits for the result. Generation belongs to moving bounds alone.
pub(super) const COLUMN: u32 = 0;
const VALIDITY: u32 = 1;
const LENGTH: u32 = 2;
const GATHER: u32 = 3;
const ANY: u32 = 4;
const ALL: u32 = 5;
const TEST: u32 = 6;
const EXPAND: u32 = 7;

impl Frame {
    pub(super) fn evaluation(&self,expr:usize,result:u32) -> VortexResult<Work> {
        let base = u32::try_from(expr)?.checked_mul(8).ok_or_else(|| vortex_err!("too many expressions"))?;
        Ok(Work::Eval(self.own.node(),ExprId(base | result),Generation(0)))
    }
}

fn array(v:Option<&Value>) -> VortexResult<&ArrayRef> {
    v.and_then(Value::downcast_ref).ok_or_else(|| vortex_err!("expected a list part"))
}

// The plan guarantees non-null integer boundaries. Convert a selected
// buffer once and borrow its slice for the entire mapping.
fn numbers(a:&ArrayRef,ctx:&mut ExecutionCtx) -> VortexResult<PrimitiveArray> {
    a.cast(DType::Primitive(PType::U64,NonNullable))?.execute::<PrimitiveArray>(ctx)
}

impl Layout<'_> {
    fn list_input<'a>(&mut self,col:&'a Placed<false>,ids:&mut Expressions,span:&Range<u64>,
        under:&Rows) -> VortexResult<Lower<(&'a Placed<false>,Option<Id>)>> {
        if let Shape::Validity { .. } = col.plan.shape() {
            let v = col.child(1)?;
            let root = Expr::new_root(v.plan.dtype().clone());
            let flags = bound!(self.part(v,ids,&root,span,under,under.count(),false));
            return Ok(Continue((col.child(0)?,Some(flags))))
        }
        Ok(Continue((col,None)))
    }


    // A list with flags has a single logical split. Its inputs, including
    // validity, are assigned by role, independent of child ordering.
    pub(super) fn list(&mut self,col:&Placed<false>,ids:&mut Expressions,expr:&Expr,span:&Range<u64>,
                       under:&Rows,key:Work,fallible:bool) -> VortexResult<Lower> {
        let (list,flags) = bound!(self.list_input(col,ids,span,under));
        let mut split = ids.split(list.plan.as_ref().into(),col.plan.dtype(),expr,&|_| true)?;
        let mut inputs = Vec::new();
        let parts = std::mem::take(&mut split.parts);
        let ranges = split.inputs.iter().any(|i| matches!(i,Input::List { .. }));
        for (i,input) in split.inputs.iter_mut().enumerate() {
            let dtype = split.scope.as_struct_fields().field_by_index(i).unwrap();
            let id = match *input {
                Input::Validity { negate,.. } => {
                    let k = col.at.evaluation(usize::from(negate),VALIDITY)?;
                    let session = self.l.session.clone();
                    self.push(k,span.clone(),under.clone(),span.end,flags.into_iter().collect(),Box::new(move |input| {
                        let mut ctx = ExecutionCtx::new(session.clone());
                        let values = match input.values.first() {
                            Some(v) => array(*v)?.clone().execute::<BoolArray>(&mut ctx)?.to_mask_fill_null_false(&mut ctx)?,
                            None => Mask::new_true(input.under.count().try_into()?),
                        };
                        Ok(array_step(BoolArray::from_iter(values.iter().map(|v| v ^ negate)).into_array()))
                    }))
                }
                Input::Length { source,.. } => {
                    if !ranges && parts[source].child == Child::Sizes {
                        bound!(self.mapping(list,ids,span,under,flags,Some(dtype.clone())))
                    } else {
                        let mapping = bound!(self.mapping(list,ids,span,under,flags,None));
                        let dtype = dtype.clone();
                        self.push(list.at.evaluation(0,LENGTH)?,span.clone(),under.clone(),list.reach.end,vec![mapping],
                            Box::new(move |input| {
                                let map = input.values[0].and_then(Value::downcast_ref::<Arc<Elements>>)
                                    .ok_or_else(|| vortex_err!("missing element ranges"))?;
                                let a = PrimitiveArray::from_option_iter(map.spans().map(|l| l.length())).into_array();
                                Ok(array_step(a.cast(dtype.clone())?))
                            }))
                    }
                }
                Input::List { elements,reduce,.. } => {
                    let mapping = bound!(self.mapping(list,ids,span,under,flags,None));
                    let Some(value) = self.slots.value(mapping) else { return Ok(Break((mapping,None))) };
                    let map = value.downcast_ref::<Arc<Elements>>().ok_or_else(|| vortex_err!("missing element ranges"))?.clone();
                    let (_,mut child,_) = list.list()?;
                    let previous = self.root_end.replace(list.reach.end);
                    let result = self.elements(&mut child,ids,&parts[elements],reduce,mapping,map,dtype.clone(),span,under);
                    self.root_end = previous;
                    bound!(result)
                }
                _ => vortex_bail!("unexpected list input"),
            };
            inputs.push(id);
            *input = Input::Direct(i);
            let expr = Expr::new_root(dtype);
            split.parts.push(Part { child:Child::Each,id:ids.intern(&expr),expr });
        }
        let residual = Residual::new(split,vec![1;inputs.len()])?;
        let session = self.l.session.clone();
        let recipe = if fallible { residual.packed(session) } else { residual.project(session) };
        Ok(Continue(self.push(key,span.clone(),under.clone(),span.end,inputs,recipe)))
    }

    fn mapping(&mut self,list:&Placed<false>,ids:&mut Expressions,span:&Range<u64>,under:&Rows,
               flags:Option<Id>,length:Option<DType>) -> VortexResult<Lower> {
        let key = if length.is_some() { list.at.evaluation(0,LENGTH)? }
            else { Work::Decode(list.within()) };
        if let Some(id) = self.find(&key,span,under) { return Ok(Continue(id)) }
        let (mut offsets,elements,mut sizes) = list.list()?;
        let views = sizes.is_some();
        let mut needs:Vec<_> = flags.into_iter().collect();
        if length.is_none() {
            let rows = if views { under.clone() } else {
                Rows::from(boundaries(under.as_set()).map_err(|_| vortex_err!("offset selection overflow"))?)
            };
            let root = Expr::new_root(offsets.plan.dtype().clone());
            needs.push(bound!(self.child_part(&mut offsets,ids,&root,&rows)));
        }
        if let Some(sizes) = sizes.as_mut() {
            let root = Expr::new_root(sizes.plan.dtype().clone());
            needs.push(bound!(self.child_part(sizes,ids,&root,under)));
        }
        let session = self.l.session.clone();
        let count = elements.plan.rows();
        let recipe = Box::new(move |input:Inputs<'_,Engine>| {
            let mut ctx = ExecutionCtx::new(session.clone());
            let mut values = input.values.iter().copied();
            let valid = if flags.is_some() {
                Some(array(values.next().flatten())?.clone().execute::<BoolArray>(&mut ctx)?
                    .to_mask_fill_null_false(&mut ctx)?.iter().collect::<Vec<_>>())
            } else { None };
            let first = numbers(array(values.next().flatten())?,&mut ctx)?;
            let first = first.as_slice::<u64>();
            if let Some(dtype) = &length {
                let a = PrimitiveArray::from_option_iter(first.iter().copied().enumerate().map(|(i,n)|
                    valid.as_ref().is_none_or(|v| v[i]).then_some(n))).into_array();
                return Ok(array_step(a.cast(dtype.clone())?))
            }
            let sizes;
            let mapping = if views {
                sizes = numbers(array(values.next().flatten())?,&mut ctx)?;
                Mapping::Views { offsets:first,sizes:sizes.as_slice::<u64>() }
            } else { Mapping::Offsets(first) };
            let result = mapping.resolve_packed(input.under.as_set(),valid.as_deref(),count)
                .map_err(|e| vortex_err!("invalid selected lists: {e:?}"))?;
            let weight = size_of::<scandal_next_list::List>() * input.under.count() as usize;
            Ok(Step::Ready(Value::new(Arc::new(result.into_owned())),weight))
        });
        let id = self.push(key,span.clone(),under.clone(),list.reach.end,needs,recipe);
        self.slots.observe(id);
        Ok(Continue(id))
    }

    pub(super) fn child_part(&mut self,col:&mut Placed<false>,ids:&mut Expressions,expr:&Expr,rows:&Rows)
        -> VortexResult<Lower> {
        let span = col.at.rows.clone();
        col.path = Some(Path::from(&[][..]));
        self.slots.hold(&col.at,col.plan.held());
        let field = DictPushdownCompiler::rewrite_single_column(expr).map(|(f,_)| f);
        let needed = |p:&Path| p.first().is_none_or(|&i| field.is_none_or(|f| f == i));
        col.visit(self.l,&needed,span.clone(),&|r| rows.as_set().first_at_or_after(r),self.slots,&mut vec![])?;
        let prior = self.root_end.replace(col.reach.end);
        let result = self.part(col,ids,expr,&span,rows,rows.count(),false);
        self.root_end = prior;
        result
    }

    fn elements(&mut self,col:&mut Placed<false>,ids:&mut Expressions,part:&Part,reduce:Option<Reduction>,
                mapping:Id,map:Arc<Elements>,dtype:DType,span:&Range<u64>,parents:&Rows) -> VortexResult<Lower> {
        if let Some(reduction) = reduce {
            return self.quantify(col,ids,part,reduction,mapping,map,dtype,span,parents)
        }
        let rows = Rows::from(map.rows().clone());
        let mut inputs = vec![];
        if rows.count() > 0 { inputs.push(bound!(self.child_part(col,ids,&part.expr,&rows))); }
        let session = self.l.session.clone();
        let element = part.expr.dtype().clone();
        let recipe = Box::new(move |input:Inputs<'_,Engine>| {
            let mut ctx = ExecutionCtx::new(session.clone());
            let mut values = if input.values.is_empty() {
                builder_with_capacity_in(&element,0,BufferAllocatorRef::static_ref()).finish()
            } else { array(input.values[0])?.clone() };
            let offsets = map.new_offsets().map_err(|_| vortex_err!("list length overflow"))?;
            if map.lists().zip(&offsets).any(|(list,&offset)| list.elements().start != offset) {
                let take = PrimitiveArray::from_iter(map.lists().flat_map(|l| l.elements()));
                values = values.take(take.into_array())?;
            }
            let valid = if dtype.is_nullable() {
                Validity::Array(BoolArray::from_iter(map.spans().map(|l| l.length().is_some())).into_array())
            } else { Validity::NonNullable };
            Ok(array_step(ListArray::try_new(values,PrimitiveArray::from_iter(offsets).into_array(),valid,&mut ctx)?.into_array()))
        });
        let key = col.at.evaluation(part.id.0,GATHER)?;
        Ok(Continue(self.push(key,span.clone(),parents.clone(),col.reach.end,inputs,recipe)))
    }
}
