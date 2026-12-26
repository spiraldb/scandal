//! The element filter runs on distinct positions. Only the final take
//! restores occurrences and repeats the matching physical parents.
use super::*;
use crate::condition::fields_read;
use crate::fields::{Field,Fields};
use scandal::compile::{ScanMasks,apply_bound_rebound};
use scandal::kernel::project::execute_projected_array;
use scandal::plan::{FieldOrdinal,UnnestSpec};
use scandal_next_list::Policy;
use vortex_array::dtype::Field as StepField;
use vortex_array::arrays::ConstantArray;
use vortex_array::scalar::Scalar;
use scandal::plan::UnnestNullHandling;
use vortex_expr::{get_item,is_not_null,root};

fn column(dtype:&DType,path:&[FieldOrdinal]) -> VortexResult<Expr> {
    let mut expr = root();
    let mut dt = dtype.clone();
    for i in path {
        let fields = dt.as_struct_fields();
        expr = get_item(fields.names()[i.0].clone(),expr);
        dt = fields.field_by_index(i.0).unwrap();
    }
    if dt.is_struct() { expr = is_not_null(expr); }
    expr.bind(dtype)
}

impl Layout<'_> {
    // Input::build restores the enclosing structs. Read only the named
    // field or the flag at a nullable struct prefix.
    pub(in crate::lattice) fn parent_column(&mut self,group:&Placed,ids:&mut Expressions,
        field:&Field,span:&Range<u64>,under:&Rows) -> VortexResult<Lower> {
        let col = group.column(field.path[0].0);
        let expr = column(col.plan.dtype(),&field.path[1..])?;
        self.part(col,ids,&expr,span,under,under.count(),false)
    }

    pub(in crate::lattice) fn expansion(&mut self,group:&Placed,ids:&mut Expressions,span:&Range<u64>,
        under:&Rows,spec:&UnnestSpec,limit:u64) -> VortexResult<Option<Lower>> {
        let root = group.plan.dtype();
        let list = Fields::new(root).named(spec.list_path.parts().iter().map_while(|f| match f {
            StepField::Name(n) => Some(n), _ => None,
        }))?;
        let path = &list.path;
        let col = group.column(path[0].0);
        if !col.in_parts(&path[1..]) { return Ok(None) }
        let mut chunks = vec![];
        let mut left = if spec.post_filter.is_some() { u64::MAX } else { limit };
        let result = self.expand(group,col,&path[1..],ids,span,under,&RowSet::empty(),spec,path,&mut left,&mut chunks)?;
        if let Break(id) = result { return Ok(Some(Break(id))) }
        let dtype = spec.projection.dtype().clone();
        let recipe = Box::new(move |input:Inputs<'_,Engine>| {
            if input.values.is_empty() { return Ok(Step::Ready(Value::new(()),0)) }
            let arrays = input.values.iter().map(|v| array(*v).cloned()).collect::<VortexResult<Vec<_>>>()?;
            let result = if arrays.len() == 1 { arrays[0].clone() }
                else { vortex_array::arrays::ChunkedArray::try_new(arrays,dtype.clone())?.into_array() };
            if result.is_empty() { return Ok(Step::Ready(Value::new(()),0)) }
            Ok(array_step(if result.len() as u64 > limit { result.slice(0..limit as usize)? } else { result }))
        });
        Ok(Some(Continue(self.push(Work::Emit,span.clone(),under.clone(),span.end,chunks,recipe))))
    }

    fn expand(&mut self,group:&Placed,col:&Placed<false>,tail:&[FieldOrdinal],ids:&mut Expressions,
        span:&Range<u64>,under:&Rows,hidden:&RowSet,spec:&UnnestSpec,path:&Path,left:&mut u64,chunks:&mut Vec<Id>) -> VortexResult<Lower<()>> {
        if matches!(col.plan.shape(),Shape::Concat { .. }) {
            col.check_coverage(span,under)?;
            for (_,child) in &col.children {
                if *left == 0 { break }
                let range = child.at.rows.start.max(span.start)..child.at.rows.end.min(span.end);
                if range.is_empty() || !under.meets(&range) { continue }
                bound!(self.expand(group,child,tail,ids,&range,&under.clip(&range),hidden,spec,path,left,chunks));
            }
            return Ok(Continue(()))
        }
        let (list,flags) = bound!(self.list_input(col,ids,span,under));
        if !matches!(list.plan.shape(),Shape::List { .. }) {
            // A null ancestor hides even a nonempty physical list.
            let mut parents = under.clone();
            let mut hidden = hidden.clone();
            if let Some(id) = flags {
                self.slots.observe(id);
                let Some(value) = self.slots.value(id) else { return Ok(Break((id,None))) };
                let mut ctx = ExecutionCtx::new(self.l.session.clone());
                let bits = array(Some(value))?.clone().execute::<BoolArray>(&mut ctx)?.to_mask_fill_null_false(&mut ctx)?;
                parents = Rows::from(under.as_set().try_intersect_by_rank(&bits)?);
                if spec.null_handling.preserves_nulls() {
                    hidden = hidden.union(&under.as_set().difference(parents.as_set()));
                    parents = under.clone();
                } else if parents.count() == 0 { return Ok(Continue(())) }
            }
            let (child,rest) = if let Shape::Struct { .. } = list.plan.shape() {
                (list.child(tail[0].0)?,&tail[1..])
            } else { (list,tail) };
            return self.expand(group,child,rest,ids,span,&parents,&hidden,spec,path,left,chunks)
        }
        let mapping = bound!(self.mapping(list,ids,span,under,flags,None));
        let Some(value) = self.slots.value(mapping) else { return Ok(Break((mapping,None))) };
        let map = value.downcast_ref::<Arc<Elements>>().ok_or_else(|| vortex_err!("missing list mapping"))?.clone();
        let map = if hidden.is_empty() { map } else { Arc::new(map.mask_parents(hidden)) };
        let (_,mut elements,sizes) = list.list()?;
        let policy = match spec.null_handling {
            UnnestNullHandling::Drop => Policy::Drop,
            UnnestNullHandling::PreserveNulls => Policy::PreserveNulls,
            UnnestNullHandling::PreserveNullsAndEmpty => Policy::PreserveNullsAndEmpty,
        };
        let synthetic = if spec.null_handling.preserves_nulls() && let Some(test) = &spec.element_filter
            && map.spans().any(|l| l.elements().is_empty() && l.unnest_count(policy,true) > 0) {
            let mut ctx = ExecutionCtx::new(self.l.session.clone());
            let null = ConstantArray::new(Scalar::null(elements.plan.dtype().as_nullable()),1).into_array();
            apply_bound_rebound(null,test)?.execute::<BoolArray>(&mut ctx)?.to_mask_fill_null_false(&mut ctx)?.true_count() > 0
        } else { true };
        let cap = if sizes.is_none() { *left } else { u64::MAX };
        let finish = |lay:&mut Self,ids:&mut Expressions,child:&mut Placed<false>,hits:RowSet,_| {
            let selection = map.first(u64::MAX).retain(&hits).prefix(*left,policy,synthetic);
            lay.occurrences(group,col,child,ids,span,under,spec,path,left,chunks,policy,synthetic,selection)
        };
        if let Some(expr) = &spec.element_filter {
            let previous = self.root_end.replace(list.reach.end);
            let result = self.probe_elements(&elements,ids,expr,mapping,&map,None,cap,finish);
            self.root_end = previous;
            result
        } else {
            self.occurrences(group,col,&mut elements,ids,span,under,spec,path,left,chunks,policy,synthetic,map.prefix(*left,policy,synthetic))
        }
    }

    fn occurrences(&mut self,group:&Placed,col:&Placed<false>,elements:&mut Placed<false>,ids:&mut Expressions,
        span:&Range<u64>,under:&Rows,spec:&UnnestSpec,path:&Path,left:&mut u64,chunks:&mut Vec<Id>,
        policy:Policy,synthetic:bool,selection:Elements) -> VortexResult<Lower<()>> {
        let n = selection.unnest_count(policy,synthetic).map_err(|_| vortex_err!("unnest count overflow"))?;
        if n == 0 { return Ok(Continue(())) }
        let rows = Rows::from(selection.rows().clone());
        let parents = Rows::from(RowSet::from_indices(selection.lists().filter(|l| l.unnest_count(policy,synthetic) > 0)
            .map(|l| l.parent).collect())?);
        *left -= n;

        let row = UnnestSpec::virtual_row_dtype(group.plan.dtype(),&spec.list_path,spec.null_handling)?;
        let mut fields = Fields::new(&row);
        let mut masks = ScanMasks::referenced_field_masks(&spec.projection);
        if let Some(post) = &spec.post_filter { masks.extend(ScanMasks::referenced_field_masks(post)); }
        let refs = fields_read(&mut fields,masks)?;
        let input = fields.input(&refs,&Expr::new_root(row))?;
        let mut needs = vec![];
        let mut columns = vec![];
        for field in &fields.columns {
            let element = field.path.strip_prefix(&path[..]);
            let index = needs.len();
            if let Some(tail) = element {
                if rows.count() > 0 {
                    let expr = column(elements.plan.dtype(),tail)?;
                    needs.push(bound!(self.child_part(elements,ids,&expr,&rows)));
                }
            } else {
                needs.push(bound!(self.parent_column(group,ids,field,span,&parents)));
            }
            columns.push((element.is_some(),index,field.dtype.clone()));
        }
        let session = self.l.session.clone();
        let spec = spec.clone();
        let key = col.at.evaluation(ids.intern(&spec.projection).0,EXPAND)?;
        chunks.push(self.push(key,span.clone(),under.clone(),span.end,needs,Box::new(move |args| {
            let mut ctx = ExecutionCtx::new(session.clone());
            let ranks = parents.as_set().ranks();
            let (p,e):(Vec<_>,Vec<_>) = selection.unnest(policy,synthetic)
                .map(|(p,e)| (ranks.before(p),e)).unzip();
            let parents = PrimitiveArray::from_iter(p).into_array();
            let children = if spec.null_handling.is_drop() { PrimitiveArray::from_iter(e.into_iter().flatten()).into_array() }
                else { PrimitiveArray::from_option_iter(e).into_array() };
            let mut row = input.build(n.try_into()?,|i| {
                let (element,index,dtype) = &columns[i];
                if !element { return array(args.values[*index])?.take(parents.clone()) }
                if rows.count() == 0 {
                    let missing = if dtype.is_struct() { Scalar::from(false) } else { Scalar::null(dtype.as_nullable()) };
                    return Ok(ConstantArray::new(missing,n.try_into()?).into_array())
                }
                let a = array(args.values[*index])?.take(children.clone())?;
                if dtype.is_struct() && a.dtype().is_nullable() {
                    let bits = a.execute::<BoolArray>(&mut ctx)?.to_mask_fill_null_false(&mut ctx)?;
                    return Ok(BoolArray::from_iter(bits.iter()).into_array())
                }
                Ok(a)
            })?;
            if let Some(post) = &spec.post_filter {
                let mask = apply_bound_rebound(row.clone(),post)?.execute::<BoolArray>(&mut ctx)?.to_mask_fill_null_false(&mut ctx)?;
                row = row.filter(mask)?;
            }
            Ok(array_step(execute_projected_array(apply_bound_rebound(row,&spec.projection)?,&mut ctx)?))
        })));
        Ok(Continue(()))
    }
}

impl Placed<false> {
    fn in_parts(&self,tail:&[FieldOrdinal]) -> bool {
        match self.plan.shape() {
            Shape::Concat { .. } => self.children.iter().all(|(_,c)| c.in_parts(tail)),
            Shape::Validity { .. } => self.child(0).is_ok_and(|c| c.in_parts(tail)),
            Shape::Struct { .. } => tail.split_first().is_some_and(|(i,rest)| self.child(i.0).is_ok_and(|c| c.in_parts(rest))),
            Shape::List { .. } => tail.is_empty(),
            _ => false,
        }
    }
}
