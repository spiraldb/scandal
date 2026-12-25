//! Lower a chosen expression to the splitter's parts in input order.
//! Only the frontier assigns a selection or selects the table alternative.
use super::*;
use crate::plan::{ColumnPlan, Shape};
use crate::recipes::{self, Residual};
use crate::split::{self, Child, Expressions};
use scandal_next_core::seam::{ExprId, Inputs, Step};
use vortex_array::ArrayRef;
use vortex_array::scalar_fn::builtin::pack::Pack;
use vortex_array::arrays::ChunkedArray;
use vortex_array::expr::BoundExpression as Expr;
use vortex_array::IntoArray;

use super::region::{Column,Group};
use super::slots::{Layout, array_step};

impl Layout<'_> {
    pub fn expression(&mut self, group: &Group, ids: &mut Expressions, live: &crate::region::Rows,
                      span: Range<u64>, under: Rows, condition: Option<ConditionId>) -> VortexResult<Id> {
        let expr = match condition {
            Some(id) => self.l.query.conditions.get(id).expr(),
            None => {
                let Some((_,Output::Project(expr))) = &self.l.query.projection else { vortex_bail!("expected project") };
                expr
            }
        };
        let split = ids.split(split::Node::Struct,group.plan.dtype(),expr,&|_| true)?;
        let mut inputs = vec![];
        for part in &split.parts {
            let Child::Field(i) = part.child else { vortex_bail!("unexpected root child") };
            let col = group.column(i);
            let remaining = live.count(span.start..col.at.rows.end);
            inputs.push(self.part(col,ids,&part.expr,&span,&under,remaining,part.fallible)?);
        }
        if split.inputs.is_empty() {
            let recipe = Arc::new(|input: Inputs<'_,Engine>| {
                Ok(array_step(vortex_array::arrays::StructArray::try_new(Default::default(),vec![],
                    input.under.count().try_into()?,vortex_array::validity::Validity::NonNullable)?.into_array()))
            });
            inputs.push(self.push(Work::Decode(group.at.own.clone()),span.clone(),under.clone(),span.end,vec![],recipe));
        }
        let widths = vec![1; split.parts.len()];
        let residual = Residual::new(split,widths)?;
        let session = self.l.session.clone();
        let (work,recipe) = if let Some(id) = condition {
            let generation = Generation(self.l.query.conditions.get(id).generation());
            (Work::Eval(group.at.node.id().clone(), ExprId(ids.intern(expr).0.try_into()?), generation),residual.conjunct(session))
        } else { (Work::Emit,residual.project(session)) };
        Ok(self.push(work,span.clone(),under,span.end,inputs,recipe))
    }

    fn part(&mut self, col: &Column, ids: &mut Expressions, expr: &Expr, span: &Range<u64>,
            under: &Rows, remaining: u64, fallible: bool) -> VortexResult<Id> {
        let at = &col.at;
        let plan = &col.plan;
        let key = Work::Eval(at.node.id().clone(),ExprId(ids.intern(expr).0.try_into()?),Generation(0));
        if let Some(id) = self.find(&key,span,under) { return Ok(id) }
        // A sibling can guard a fallible call. Keep errors in packed row
        // coordinates until the residual reaches the corresponding branch.
        if fallible && !expr.is_root() {
            let raw = Expr::new_root(plan.dtype().clone());
            let array = self.part(col,ids,&raw,span,under,remaining,false)?;
            let evaluate = recipes::entries(self.l.session.clone(),expr.clone());
            let recipe = Arc::new(move |input: Inputs<'_,Engine>| {
                let rows = 0..input.under.count();
                let packed = Rows::all(rows.clone());
                evaluate(Inputs { rows, under: &packed, values: input.values, bytes: input.bytes })
            });
            return Ok(self.push(key,span.clone(),under.clone(),span.end,vec![array],recipe))
        }
        let mut inputs = vec![];
        let mut widths = vec![];
        let mut shape = split::Node::Leaf;
        match plan.shape() {
            Shape::Concat { row_ends, .. } => {
                let first = row_ends.partition_point(|&end| at.rows.start+end <= span.start);
                for (i,&end) in row_ends.iter().enumerate().skip(first) {
                    let start = if i == 0 { 0 } else { row_ends[i-1] };
                    let rows = at.rows.start+start..at.rows.start+end;
                    if rows.start >= span.end { break }
                    if !under.meets(&rows) { continue }
                    let current;
                    let child = match col.pages.binary_search_by_key(&i,|(j,_)| *j) {
                        Ok(index) => &col.pages[index].1,
                        Err(_) => {
                            current = Column::new(at.child(i,rows.clone())?,plan.get(i)?);
                            self.book.hold(&current.at,current.plan.held());
                            &current
                        }
                    };
                    let range = rows.start.max(span.start)..rows.end.min(span.end);
                    inputs.push(self.part(child,ids,expr,&range,&under.clip(&range),remaining.min(end-start),fallible)?);
                }
                if inputs.len() == 1 { return Ok(inputs[0]) }
                let dtype = expr.dtype().clone();
                let recipe = Arc::new(move |input: Inputs<'_,Engine>| {
                    let chunks: Vec<_> = input.values.into_iter().map(|v| v.and_then(Value::downcast_ref::<ArrayRef>).cloned()
                        .ok_or_else(|| vortex_err!("missing chunk"))).collect::<VortexResult<_>>()?;
                    Ok(array_step(ChunkedArray::try_new(chunks,dtype.clone())?.into_array()))
                });
                let work = if expr.is_root() { Work::Decode(at.own.clone()) } else { key };
                return Ok(self.push(work,span.clone(),under.clone(),span.end,inputs,recipe))
            }
            Shape::Leaf(leaf) => {
                let id = self.leaf(at,leaf,span.clone(),under.clone())?;
                if expr.is_root() { return Ok(id) }
                inputs.push(id);
            }
            Shape::Dict { codes, values } => {
                let codes = Column::new(at.child(0,at.rows.clone())?,codes.clone());
                let codes = self.part(&codes,ids,&Expr::new_root(codes.plan.dtype().clone()),span,under,remaining,false)?;
                let identity = expr.is_root() || expr.is::<Pack>() && expr.children().iter().all(Expr::is_root);
                if !fallible && !identity && let Some(entries) = self.book.entries(values) {
                    shape = plan.as_ref().into();
                    let split = ids.split(shape,plan.dtype(),expr,&|_| true)?;
                    let value = self.cell(at,values.entries().erase())?;
                    let (domain,_) = self.book.table_domain(value,at,entries)?;
                    let range = 0..entries.min(65536);
                    let paid = split.parts.iter().filter(|p| p.child == Child::Values).all(|p| {
                        let work = Work::Eval(domain.node.id().clone(),ExprId(p.id.0 as u32),Generation(0));
                        self.find(&work,&range,&Rows::all(range.clone())).is_some()
                    });
                    if !split.parts.is_empty() && split.parts.iter().all(|p| !p.fallible)
                        && (paid || Lattice::share(remaining,entries,3.,1.)) {
                        for p in &split.parts {
                            if p.child == Child::Codes { widths.push(1); inputs.push(codes) }
                            else {
                                let (_,parts) = self.table(at,values,&p.expr,ids)?;
                                widths.push(parts.len());
                                inputs.extend(parts);
                            }
                        }
                        let recipe = Residual::new(split,widths)?.project(self.l.session.clone());
                        return Ok(self.push(key,span.clone(),under.clone(),span.end,inputs,recipe))
                    }
                    shape = split::Node::Leaf;
                }
                let table = self.cell(at,values.entries().erase())?;
                let session = self.l.session.clone();
                let recipe = Arc::new(move |input: Inputs<'_,Engine>| {
                    let dict = held(input.values[0])?.downcast::<Dictionary>().map_err(|_| vortex_err!("missing dictionary"))?;
                    let codes = input.values[1].and_then(Value::downcast_ref::<ArrayRef>).ok_or_else(|| vortex_err!("expected codes"))?;
                    let codes = dict.checked(codes.clone(),&mut ExecutionCtx::new(session.clone()))?;
                    Ok(array_step(dict.select(codes)?))
                });
                let id = self.push(Work::Decode(at.own.clone()),span.clone(),under.clone(),span.end,vec![table,codes],recipe);
                if expr.is_root() { return Ok(id) }
                inputs.push(id);
            }
            Shape::Struct { validity,.. } => {
                shape = split::Node::Struct;
                let split = ids.split(shape,plan.dtype(),expr,&|_| true)?;
                for p in &split.parts {
                    let (index,child) = match p.child {
                        Child::Field(i) => (i,plan.field(i)?),
                        Child::Validity => (plan.dtype().as_struct_fields().nfields(),validity.clone().unwrap()),
                        _ => vortex_bail!("unexpected struct child"),
                    };
                    let child = Column::new(at.child(index,at.rows.clone())?,child);
                    inputs.push(self.part(&child,ids,&p.expr,span,under,remaining,p.fallible)?);
                    widths.push(1);
                }
            }
            _ => vortex_bail!("column must be described before evaluating a part"),
        }
        let split = ids.split(shape,plan.dtype(),expr,&|_| true)?;
        let recipe = Residual::new(split,widths)?.project(self.l.session.clone());
        Ok(self.push(key,span.clone(),under.clone(),span.end,inputs,recipe))
    }

    pub fn table(&mut self, at: &Place, values: &ColumnPlan, expr: &Expr, ids: &mut Expressions) -> VortexResult<(Id,Vec<Id>)> {
        let value = self.cell(at,values.entries().erase())?;
        let entries = self.book.entries(values).ok_or_else(|| vortex_err!("missing dictionary size"))?;
        let (domain,end) = self.book.table_domain(value,at,entries)?;
        let recipe = Arc::new(|input: Inputs<'_,Engine>| {
            let dict = held(input.values[0])?.downcast::<Dictionary>().map_err(|_| vortex_err!("missing dictionary"))?;
            Ok(Step::Ready(Value::new(dict.array.as_ref().clone()),0))
        });
        let array = self.push(Work::Decode(domain.own),domain.rows.clone(),Rows::all(domain.rows),end,vec![value],recipe);
        let key = Work::Eval(domain.node.id().clone(),ExprId(ids.intern(expr).0.try_into()?),Generation(0));
        let mut parts = vec![];
        for start in (0..entries).step_by(65536) {
            let range = start..entries.min(start.saturating_add(65536));
            let recipe = recipes::entries(self.l.session.clone(),expr.clone());
            parts.push(self.push(key.clone(),range.clone(),Rows::all(range),end,vec![array],recipe));
        }
        Ok((value,parts))
    }
}
