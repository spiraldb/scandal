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
        if !spec.null_handling.is_drop() { return Ok(None) }
        let root = group.plan.dtype();
        let list = Fields::new(root).named(spec.list_path.parts().iter().map_while(|f| match f {
            StepField::Name(n) => Some(n), _ => None,
        }))?;
        let path = &list.path;
        let col = group.column(path[0].0);
        if !col.in_parts(&path[1..]) { return Ok(None) }
        let mut chunks = vec![];
        let mut left = if spec.post_filter.is_some() { u64::MAX } else { limit };
        let result = self.expand(group,col,&path[1..],ids,span,under,spec,path,&mut left,&mut chunks)?;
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
        span:&Range<u64>,under:&Rows,spec:&UnnestSpec,path:&Path,left:&mut u64,chunks:&mut Vec<Id>) -> VortexResult<Lower<()>> {
        if matches!(col.plan.shape(),Shape::Concat { .. }) {
            for (_,child) in &col.children {
                if *left == 0 { break }
                let range = child.at.rows.start.max(span.start)..child.at.rows.end.min(span.end);
                if range.is_empty() || !under.meets(&range) { continue }
                bound!(self.expand(group,child,tail,ids,&range,&under.clip(&range),spec,path,left,chunks));
            }
            return Ok(Continue(()))
        }
        let (list,flags) = bound!(self.list_input(col,ids,span,under));
        if !matches!(list.plan.shape(),Shape::List { .. }) {
            // A null ancestor hides even a nonempty physical list.
            let mut parents = under.clone();
            if let Some(id) = flags {
                self.slots.observe(id);
                let Some(value) = self.slots.value(id) else { return Ok(Break((id,None))) };
                let mut ctx = ExecutionCtx::new(self.l.session.clone());
                let bits = array(Some(value))?.clone().execute::<BoolArray>(&mut ctx)?.to_mask_fill_null_false(&mut ctx)?;
                parents = Rows::from(under.as_set().try_intersect_by_rank(&bits)?);
                if parents.count() == 0 { return Ok(Continue(())) }
            }
            let (child,rest) = if let Shape::Struct { .. } = list.plan.shape() {
                (list.child(tail[0].0)?,&tail[1..])
            } else { (list,tail) };
            return self.expand(group,child,rest,ids,span,&parents,spec,path,left,chunks)
        }
        let mapping = bound!(self.mapping(list,ids,span,under,flags,None));
        let Some(value) = self.slots.value(mapping) else { return Ok(Break((mapping,None))) };
        let map = value.downcast_ref::<Arc<Elements>>().ok_or_else(|| vortex_err!("missing list mapping"))?.clone();
        let (_,mut elements,sizes) = list.list()?;
        let mut selection = map.first(u64::MAX);
        if let Some(expr) = &spec.element_filter {
            let previous = self.root_end.replace(list.reach.end);
            let cap = if sizes.is_none() { *left } else { u64::MAX };
            let result = self.probe_elements(&mut elements,ids,expr,mapping,&map,None,cap);
            self.root_end = previous;
            let (hits,_) = bound!(result);
            selection = selection.retain(&hits);
        }
        let selection = selection.first(*left);
        if selection.rows().is_empty() { return Ok(Continue(())) }
        let rows = Rows::from(selection.rows().clone());
        let parents = Rows::from(RowSet::from_indices(selection.lists().filter(|l| !l.elements().is_empty())
            .map(|l| l.parent).collect())?);
        let n = selection.unnest_count(Policy::Drop,false).map_err(|_| vortex_err!("unnest count overflow"))?;
        *left -= n;

        let row = UnnestSpec::virtual_row_dtype(group.plan.dtype(),&spec.list_path,spec.null_handling)?;
        let mut fields = Fields::new(&row);
        let mut masks = ScanMasks::referenced_field_masks(&spec.projection);
        if let Some(post) = &spec.post_filter { masks.extend(ScanMasks::referenced_field_masks(post)); }
        let refs = fields_read(&mut fields,masks)?;
        let input = fields.input(&refs,&Expr::new_root(row))?;
        let mut needs = vec![];
        for field in &fields.columns {
            let id = if let Some(tail) = field.path.strip_prefix(&path[..]) {
                let expr = column(elements.plan.dtype(),tail)?;
                bound!(self.child_part(&mut elements,ids,&expr,&rows))
            } else {
                bound!(self.parent_column(group,ids,field,span,&parents))
            };
            needs.push(id);
        }
        let element = fields.columns.iter().map(|f| f.path.starts_with(path)).collect::<Vec<_>>();
        let session = self.l.session.clone();
        let spec = spec.clone();
        let key = col.at.evaluation(ids.intern(&spec.projection).0,EXPAND)?;
        chunks.push(self.push(key,span.clone(),under.clone(),span.end,needs,Box::new(move |args| {
            let mut ctx = ExecutionCtx::new(session.clone());
            let ranks = parents.as_set().ranks();
            let (p,e):(Vec<_>,Vec<_>) = selection.unnest(Policy::Drop,false)
                .map(|(p,e)| (ranks.before(p),e.unwrap())).unzip();
            let take = [PrimitiveArray::from_iter(p).into_array(),PrimitiveArray::from_iter(e).into_array()];
            let mut row = input.build(n.try_into()?,|i| array(args.values[i])?.take(take[usize::from(element[i])].clone()))?;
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
