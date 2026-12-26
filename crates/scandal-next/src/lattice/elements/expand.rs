//! Element-only projections stay in the child domain through the filter.
//! The final take restores occurrence order for overlapping list views.
use super::*;
use scandal::plan::UnnestSpec;
use vortex_array::dtype::Field;
use vortex_expr::{get_item,is_not_null,root};

impl Layout<'_> {
    // Input::build restores the enclosing structs. Read only the named
    // field or the flag at a nullable struct prefix.
    pub(in crate::lattice) fn parent_column(&mut self,group:&Placed,ids:&mut Expressions,
        field:&crate::fields::Field,span:&Range<u64>,under:&Rows) -> VortexResult<Lower> {
        let col = group.column(field.path[0].0);
        let mut expr = root();
        let mut dtype = col.plan.dtype().clone();
        for i in &field.path[1..] {
            let fields = dtype.as_struct_fields();
            expr = get_item(fields.names()[i.0].clone(),expr);
            dtype = fields.field_by_index(i.0).unwrap();
        }
        if dtype.is_struct() { expr = is_not_null(expr); }
        self.part(col,ids,&expr.bind(col.plan.dtype())?,span,under,under.count(),false)
    }


    pub(in crate::lattice) fn expansion(&mut self,group:&Placed,ids:&mut Expressions,span:&Range<u64>,
        under:&Rows,spec:&UnnestSpec,limit:u64) -> VortexResult<Option<Lower>> {
        if !spec.null_handling.is_drop() || spec.post_filter.is_some() { return Ok(None) }
        let [Field::Name(name)] = spec.list_path.parts() else { return Ok(None) };
        let Some((field,output)) = DictPushdownCompiler::rewrite_single_column(&spec.projection) else { return Ok(None) };
        if group.plan.dtype().as_struct_fields().find(name) != Some(field.0) { return Ok(None) }
        let col = group.column(field.0);
        if !col.in_parts() { return Ok(None) }
        let mut chunks = vec![];
        let mut left = limit;
        let result = self.expand(col,ids,span,under,spec.element_filter.as_ref(),&output,&mut left,&mut chunks)?;
        if let Break(id) = result { return Ok(Some(Break(id))) }
        let dtype = output.dtype().clone();
        let recipe = Box::new(move |input:Inputs<'_,Engine>| {
            if input.values.is_empty() { return Ok(Step::Ready(Value::new(()),0)) }
            let arrays = input.values.iter().map(|v| array(*v).cloned()).collect::<VortexResult<Vec<_>>>()?;
            let result = if arrays.len() == 1 { arrays[0].clone() }
                else { vortex_array::arrays::ChunkedArray::try_new(arrays,dtype.clone())?.into_array() };
            Ok(array_step(result))
        });
        Ok(Some(Continue(self.push(Work::Emit,span.clone(),under.clone(),span.end,chunks,recipe))))
    }

    fn expand(&mut self,col:&Placed<false>,ids:&mut Expressions,span:&Range<u64>,under:&Rows,
        filter:Option<&Expr>,output:&Expr,left:&mut u64,chunks:&mut Vec<Id>) -> VortexResult<Lower<()>> {
        if matches!(col.plan.shape(),Shape::Concat { .. }) {
            for (_,child) in &col.children {
                if *left == 0 { break }
                let range = child.at.rows.start.max(span.start)..child.at.rows.end.min(span.end);
                if range.is_empty() || !under.meets(&range) { continue }
                bound!(self.expand(child,ids,&range,&under.clip(&range),filter,output,left,chunks));
            }
            return Ok(Continue(()))
        }
        let (list,flags) = if matches!(col.plan.shape(),Shape::Validity { .. }) {
            let v = col.child(1)?;
            let root = Expr::new_root(v.plan.dtype().clone());
            (col.child(0)?,Some(bound!(self.part(v,ids,&root,span,under,under.count(),false))))
        } else { (col,None) };
        let mapping = bound!(self.mapping(list,ids,span,under,flags,None));
        let Some(value) = self.slots.value(mapping) else { return Ok(Break((mapping,None))) };
        let map = value.downcast_ref::<Arc<Elements>>().ok_or_else(|| vortex_err!("missing list mapping"))?.clone();
        let (_,mut elements,sizes) = list.list()?;
        let mut selection = map.first(u64::MAX);
        if let Some(expr) = filter {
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
        let result = bound!(self.child_part(&mut elements,ids,output,&rows));
        let n = selection.unnest_count(scandal_next_list::Policy::Drop,false)
            .map_err(|_| vortex_err!("unnest count overflow"))?;
        *left -= n;
        if sizes.is_some() {
            let key = col.at.evaluation(ids.intern(output).0,EXPAND)?;
            chunks.push(self.push(key,span.clone(),under.clone(),span.end,vec![result],Box::new(move |input| {
                let indices = PrimitiveArray::from_iter(selection.lists().flat_map(|l| l.elements())).into_array();
                Ok(array_step(array(input.values[0])?.take(indices)?))
            })));
        } else { chunks.push(result); }
        Ok(Continue(()))
    }
}

impl Placed<false> {
    fn in_parts(&self) -> bool {
        match self.plan.shape() {
            Shape::Concat { .. } => self.children.iter().all(|(_,c)| c.in_parts()),
            Shape::Validity { child,.. } => matches!(child.shape(),Shape::List { .. }),
            Shape::List { .. } => true,
            _ => false,
        }
    }
}
