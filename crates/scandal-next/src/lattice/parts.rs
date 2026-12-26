//! Lower a chosen expression to the splitter's parts in input order.
//! Only the frontier assigns a selection or selects the table alternative.
use super::*;
use smallvec::SmallVec;
use crate::plan::{ColumnPlan, Shape};
use crate::fields::Path;
use scandal::plan::{BoundFieldExt,Emit};
use crate::recipes::{self, Residual};
use crate::split::{self, Child, Expressions};
use scandal_next_core::seam::{ExprId, Inputs};
use vortex_array::ArrayRef;
use vortex_array::scalar_fn::builtin::is_not_null::IsNotNull;
use vortex_array::dtype::DType;
use vortex_functions::is_null::IsNull;
use vortex_expr::traversal::{NodeExt,Transformed,TraversalOrder};
use vortex_expr::{get_item,is_not_null,root};
use vortex_array::scalar_fn::builtin::pack::Pack;

use vortex_array::expr::BoundExpression as Expr;
use vortex_array::IntoArray;

use super::slots::{Layout, array_step};

pub(super) fn direct(expr: &Expr) -> Option<Vec<(usize,Expr)>> {
    if !expr.is::<Pack>() || expr.dtype().is_nullable() { return None }
    expr.children().iter().map(|e| {
        if !e.children().first().is_some_and(Expr::is_root) || e.dtype().is_struct()
            || matches!(e.dtype(),DType::List(..)) { return None }
        Some((e.top_field_ordinal()?.0,Expr::new_root(e.dtype().clone())))
    }).collect()
}

impl Lattice {
    pub(super) fn entry(&self,id:ConditionId) -> Option<Expr> {
        self.entries[id.0 as usize].as_ref().map(|(e,_)| e.split.residual.clone())
    }

    // The first dictionary of a given physical shape can lend both
    // its compiled gather and the expression IDs that name the parts.
    // A region which already chose other IDs must keep those identities.
    pub(super) fn dictionary_split(&self,ids:&mut Expressions,codes:&DType,values:&DType,expr:&Expr)
        -> VortexResult<Arc<Residual>> {
        let slot = self.entries.iter().flatten().find(|(e,_)| &e.split.residual == expr).map(|(_,s)| s);
        let split = if let Some((c,v,bound,program)) = slot.and_then(|s| s.get()) && c == codes && v == values {
            if ids.same_ids(bound) { return Ok(program.clone()) }
            if ids.same_ids(&self.expressions) {
                *ids = bound.clone();
                return Ok(program.clone())
            }
            let mut split = program.split.clone();
            for p in &mut split.parts { p.id = ids.intern(&p.expr); }
            split
        } else {
            let node = split::Node::Dict {codes,values,entries:u64::MAX};
            let dtype = values.union_nullability(codes.nullability());
            ids.split(node,&dtype,expr,&|_| true)?
        };
        let widths = vec![1;split.parts.len()];
        let program = Arc::new(Residual::new(split,widths)?);
        if let Some(slot) = slot {
            slot.get_or_init(|| (codes.clone(),values.clone(),ids.clone(),program.clone()));
        }
        Ok(program)
    }

    pub(super) fn flags_only(&self,id:Option<ConditionId>,path:&Path) -> bool {
        self.demands.iter().any(|(goal,p,_,_)| *goal == id && p == path)
    }

    pub(super) fn all_demands_are_flags(&self,path:&Path) -> bool {
        (self.flags_only(None,path) || !self.query.columns[..self.query.projected].iter().any(|f| f.path.starts_with(path)))
            && self.query.conditions.iter().all(|c| self.flags_only(Some(c.id()),path)
                || !c.input.columns.iter().any(|&i| self.query.columns[i].path.starts_with(path)))
    }

    pub(super) fn direct(&self) -> bool {
        self.pack.is_some()
    }
}

impl Facts {
    /// The pack owns a dense list of input slots in output order. When a
    /// description completes only unfinished arguments need another walk.
    pub(super) fn project(&mut self, l:&Lattice, pack:&[(usize,Expr)], span:Range<u64>,
                          under:Rows, end:u64) -> VortexResult<Option<Ask<Engine>>> {
        let mut lay = Arc::make_mut(&mut self.slots).layout(l,span.start)?;

        let first = self.inputs.is_empty();
        let mut pending = self.waiting.drain().flat_map(|(_,positions)| positions).collect::<Vec<_>>();
        pending.sort_unstable();
        if first { self.inputs.resize(pack.len(),None); }
        let n = if first { pack.len() } else { pending.len() };
        // One open and decode per new field, then the pack. A packed
        // description or a reused input can make this an overestimate.
        lay.reserve(2*n+1);
        for j in 0..n {
            let i = if first { j } else { pending[j] };
            let (edge,root) = &pack[i];
            let col = self.path.last().unwrap().column(*edge);
            if matches!(col.plan.shape(),Shape::Leaf(_)) {
                #[cfg(any(test, feature = "planner-work"))]
                work::count(|t| t.visits += 1);
                self.inputs[i] = Some((lay.decode(&col.at,&[(&col.at,&col.plan)],span.clone(),under.clone())?,None));
                continue
            }
            let col = Arc::make_mut(&mut self.path).last_mut().unwrap().follow(&[*edge])?;
            let ready = col.branch() && col.visit(l,&|_| true,span.clone(),
                &|r| under.as_set().first_at_or_after(r),lay.slots,Arc::make_mut(&mut self.sources))?;
            if !ready && (!col.branch() || col.gate(&under,lay.slots,&|_| true,false,&|_| false,&mut |_| {}).is_some()) {
                col.release(&mut lay,&mut self.pending,&|_| true,&under,&span,&RowSet::empty(),&mut Route::from_slice(&[*edge]))?;
                self.waiting.entry(*edge).or_default().push(i);
            } else {
                self.inputs[i] = Some(lay.output_column(col,&mut self.expressions,root,&span,&under)?.continue_value().expect("direct field"));
            }
        }
        if !self.waiting.is_empty() {
            vortex_ensure!(!self.pending.is_empty(),"missing projected description");
            return Ok(lay.enter())
        }
        let names = l.query.expression().unwrap().dtype().as_struct_fields().names().clone();
        let mut inputs = SmallVec::<[Id;4]>::with_capacity(self.inputs.len());
        for (first,codes) in self.inputs.drain(..).map(Option::unwrap) {
            inputs.push(first);
            inputs.extend(codes);
        }
        let id = lay.pack(Work::Emit,span.clone(),under.clone(),&inputs,names);
        let id = lay.slots.subscribe(id);
        let ask = lay.finish(span.end == end);
        self.reserve(under.count());
        let mut step = Candidate::new(Goal::Emit(0),span);
        step.under = under;
        self.pending.entry(id).or_default().0.push(step);
        Ok(ask)
    }
}

impl Placed<false> {
    pub(super) fn check_coverage(&self,span:&Range<u64>,under:&Rows) -> VortexResult<()> {
        // Placed concat children are disjoint and ordered. Only gaps can
        // lose selected rows, including the two ends of a sparse walk.
        let Some(bounds) = under.as_set().bounds() else { return Ok(()) };
        vortex_ensure!(span.start <= bounds.start && bounds.end <= span.end, "selection outside concat span");
        let mut end = bounds.start;
        for (_,child) in &self.children {
            let rows = &child.at.rows;
            vortex_ensure!(rows.start <= end || !under.meets(&(end..rows.start)), "selection in concat gap");
            end = end.max(rows.end);
            if end >= bounds.end { return Ok(()) }
        }
        vortex_bail!("selection past last placed concat child")
    }
}

impl Layout<'_> {
    pub fn expression(&mut self, group: &Placed, ids: &mut Expressions, live: &crate::region::Rows,
                      span: Range<u64>, under: Rows, test: Option<(ConditionId,Work,Expr)>, remaining:u64) -> VortexResult<Lower> {
        if test.is_none() && let Some((input,Output::Unnest(program))) = &self.l.query.projection {
            if let Emit::Unnest(spec) = program.emit()
                && let Some(result) = self.expansion(group,ids,&span,&under,spec,remaining)? {
                return Ok(result)
            }
            let mut columns = vec![];
            for field in &self.l.query.columns[..self.l.query.projected] {
                columns.push(bound!(self.parent_column(group,ids,field,&span,&under)));
            }
            let recipe = recipes::unnest(self.l.ctx.session().clone(),program.clone(),input.clone(),remaining);
            return Ok(Continue(self.push(Work::Emit,span.clone(),under,span.end,columns,recipe)))
        }
        let (condition,work,expr) = match &test {
            Some((id,key,expr)) => (Some(*id),*key,expr),
            None => {
                let Some((_,Output::Project(expr))) = &self.l.query.projection else { vortex_bail!("expected project") };
                (None,Work::Emit,expr)
            }
        };
        // A total single-field test has no residual above the column.
        // Make its selection directly, preserving the root test key.
        if let Some(id) = condition && !group.plan.dtype().is_nullable()
            && let Some([field]) = self.l.query.conditions.get(id).decided_by().map(|p| &p[..])
            && let Work::Eval(_,_,generation) = work {
            let col = group.column(field.0);
            let (test,advice) = if let Some((test,_)) = &self.l.entries[id.0 as usize] {
                (test.clone(),None)
            } else if self.l.query.conditions.get(id).is_advice()
                && let Some((i,probe)) = DictPushdownCompiler::rewrite_single_column(expr)
                && i == *field && DictPushdownCompiler::is_infallible_expr(&probe) {
                // A snapshot can use the same direct mask as a fixed
                // predicate, but only under its own generation.
                let leaf = split::Split::leaf(col.plan.dtype(),&probe);
                (Arc::new(Residual::new(leaf,vec![])?),Some((id,generation)))
            } else {
                return self.lower(group,ids,live,span,under,expr,work,condition)
            };
            let plain = matches!(col.plan.shape(),Shape::Leaf(_)) ||
                matches!(col.plan.shape(),Shape::Concat { .. }) &&
                    col.children.iter().all(|(_,p)| matches!(p.plan.shape(),Shape::Leaf(_)));
            if plain || matches!(col.plan.shape(),Shape::Dict { .. }) && !self.l.flags_only(Some(id),&Path::from(*field)) {
                if let Some(id) = self.find(&work,&span,&under) { return Ok(Continue(id)) }
                let remaining = live.count(span.start..col.at.rows.end);
                if let Shape::Dict { codes, values } = col.plan.shape()
                    && let Some((residual,inputs)) = self.gather(col,codes,values,ids,&test.split.residual,&span,&under,remaining,advice)? {
                    return Ok(Continue(self.filter(work,span,under,&inputs,residual)))
                }
                let input = if matches!(col.plan.shape(),Shape::Leaf(_)) {
                    self.decode(&col.at,&[(&col.at,&col.plan)],span.clone(),under.clone())?
                } else {
                    let root = Expr::new_root(col.plan.dtype().clone());
                    bound!(self.part(col,ids,&root,&span,&under,remaining,false))
                };
                return Ok(Continue(self.filter(work,span,under,&[input],test)))
            }
        }
        self.lower(group,ids,live,span,under,expr,work,condition)
    }

    pub fn argument(&mut self, group:&Placed, ids:&mut Expressions, live:&crate::region::Rows,
                    span:Range<u64>, under:Rows, expr:&Expr) -> VortexResult<Lower> {
        let work = Work::Eval(group.at.own.node(),ExprId((2*ids.intern(expr).0).try_into()?),Generation(0));
        self.lower(group,ids,live,span,under,expr,work,None)
    }

    // A direct pack can check and pair codes with their dictionary
    // itself. Reuse a materialized column if another consumer needed it.
    pub(super) fn output_column(&mut self,col:&Placed<false>,ids:&mut Expressions,root:&Expr,
                                span:&Range<u64>,under:&Rows) -> VortexResult<Lower<(Id,Option<Id>)>> {
        if let Shape::Dict { codes,values } = col.plan.shape()
            && self.find(&Work::Decode(col.at.own),span,under).is_none() {
            let root = Expr::new_root(codes.dtype().clone());
            let codes = bound!(self.part(col.child(0)?,ids,&root,span,under,under.count(),false));
            return Ok(Continue((self.cell(&col.at,values.entries().erase())?,Some(codes))))
        }
        let id = bound!(self.part(col,ids,root,span,under,under.count(),false));
        Ok(Continue((id,None)))
    }

    pub(super) fn columns(&mut self,group:&Placed,ids:&mut Expressions,span:&Range<u64>,under:&Rows,pack:&[(usize,Expr)])
        -> VortexResult<Lower<Vec<Id>>> {
        let mut inputs = Vec::with_capacity(pack.len());
        for (index,root) in pack {
            let (first,codes) = bound!(self.output_column(group.column(*index),ids,root,span,under));
            inputs.push(first);
            inputs.extend(codes);
        }
        Ok(Continue(inputs))
    }

    fn lower(&mut self, group:&Placed, ids:&mut Expressions, live:&crate::region::Rows,
             span:Range<u64>, under:Rows, expr:&Expr, work:Work, condition:Option<ConditionId>) -> VortexResult<Lower> {
        if let Some(id) = self.find(&work,&span,&under) { return Ok(Continue(id)) }
        // A pack of top-level fields has no residual apart from naming
        // its columns. Wire the decodes straight to the output recipe.
        let argument;
        let pack = match work {
            Work::Emit => self.l.pack.as_ref(),
            _ if condition.is_none() => {
                argument = direct(expr);
                argument.as_ref()
            }
            _ => None,
        };
        if let Some(pack) = pack {
            let inputs = bound!(self.columns(group,ids,&span,&under,pack));
            let names = expr.dtype().as_struct_fields().names().clone();
            return Ok(Continue(self.pack(work,span,under,&inputs,names)))
        }
        let test = condition.and_then(|id| self.l.tests[id.0 as usize].1.as_ref());
        let residual = test.is_none().then(|| ids.split(split::Node::Struct,group.plan.dtype(),expr,&|_| true)).transpose()?;
        let split = test.map(|t| &t.split).or(residual.as_ref()).unwrap();
        // Only a single part can use the whole condition's identity on
        // a dictionary. A concat preserves that expression on each child.
        let advice = match (condition,work) {
            (Some(id),Work::Eval(_,_,generation)) if split.parts.len() == 1
                && self.l.query.conditions.get(id).is_advice() => Some((id,generation)),
            _ => None,
        };
        let mut inputs = bound!(together(split.parts.iter().map(|part| {
            let Child::Field(i) = part.child else { vortex_bail!("unexpected root child") };
            let col = group.column(i);
            let remaining = live.count(span.start..col.at.rows.end);
            self.bound_part(col,ids,&part.expr,Some(part.id),&span,&under,remaining,!DictPushdownCompiler::is_infallible_expr(&part.expr),advice)
        })));
        if split.inputs.is_empty() {
            let recipe = Box::new(|input: Inputs<'_,Engine>| {
                Ok(array_step(vortex_array::arrays::StructArray::try_new(Default::default(),vec![],
                    input.under.count().try_into()?,vortex_array::validity::Validity::NonNullable)?.into_array()))
            });
            inputs.push(self.push(Work::Decode(group.at.own),span.clone(),under.clone(),span.end,vec![],recipe));
        }
        if let Some(test) = test {
            return Ok(Continue(self.filter(work,span,under,&inputs,test.clone())))
        }
        let widths = vec![1;split.parts.len()];
        let residual = Residual::new(residual.unwrap(),widths)?;
        if condition.is_some() {
            return Ok(Continue(self.filter(work,span,under,&inputs,Arc::new(residual))))
        }
        let recipe = residual.project(self.l.ctx.session().clone());
        Ok(Continue(self.push(work,span.clone(),under,span.end,inputs,recipe)))
    }

    pub(super) fn part(&mut self, col: &Placed<false>, ids: &mut Expressions, expr: &Expr, span: &Range<u64>,
            under: &Rows, remaining: u64, fallible: bool) -> VortexResult<Lower> {
        let id = if expr.is_root() { None } else { Some(ids.intern(expr)) };
        self.bound_part(col,ids,expr,id,span,under,remaining,fallible,None)
    }

    // A concat changes the occurrence, never the bound expression.
    fn bound_part(&mut self, col:&Placed<false>, ids:&mut Expressions, expr:&Expr, id:Option<split::ExprId>,
                  span:&Range<u64>, under:&Rows, remaining:u64, fallible:bool,
                  advice:Option<(ConditionId,Generation)>) -> VortexResult<Lower> {
        #[cfg(any(test, feature = "planner-work"))]
        crate::lattice::work::count(|t| t.visits += 1);
        let at = &col.at;
        let plan = &col.plan;
        let key = if expr.is_root() { Work::Decode(at.own) } else {
            at.evaluation(id.expect("bound expression").0,elements::COLUMN)?
        };
        if let Some(id) = self.find(&key,span,under) { return Ok(Continue(id)) }
        let mut inputs = vec![];
        let mut widths = vec![];
        let mut structure = None;
        if !expr.is_root() && let Some(flags) = col.flag_input() {
            let demand = self.l.demands.iter().find(|(_,_,e,_)| e == expr).map(|(_,_,_,p)| p.clone());
            if let Some(part) = match demand {
                Some(p) => Some(p),
                None => ids.flags(expr)?,
            } {
                debug_assert_eq!(part.child,Child::Validity);
                let probe = if matches!(plan.shape(),Shape::Dict { .. }) {
                    let valid = is_not_null(root()).bind(flags.plan.dtype())?;
                    substitute(&part.expr,valid)?
                } else { part.expr };
                return self.part(flags,ids,&probe,span,under,remaining,fallible)
            }
        }
        if matches!(plan.shape(),Shape::List { .. }) ||
            matches!(plan.shape(),Shape::Validity { child,.. } if matches!(child.shape(),Shape::List { .. })) {
            return self.list(col,ids,expr,span,under,key,fallible)
        }
        match plan.shape() {
            Shape::Concat { .. } => {
                // A mixed column can have several leaf runs separated by
                // dictionaries or nested plans. Give each run one address.
                col.check_coverage(span,under)?;
                let mut pages = col.children.as_slice();
                while let Some((_,child)) = pages.first() {
                    let n = pages.iter().take_while(|(_,p)| p.joins_run(self.slots)).count().max(1);
                    let (run,rest) = pages.split_at(n);
                    pages = rest;
                    let range = child.at.rows.start.max(span.start)..run.last().unwrap().1.at.rows.end.min(span.end);
                    if range.is_empty() || !under.meets(&range) { continue }
                    let selected = under.clip(&range);
                    if n == 1 {
                        inputs.push(bound!(self.bound_part(child,ids,expr,id,&range,&selected,remaining.min(child.plan.rows()),fallible,advice)));
                    } else {
                        let leaves = run.iter().map(|(_,p)| {
                            (&p.at,&p.plan)
                        }).collect::<Vec<_>>();
                        let owner = if n == col.children.len() { at } else { &child.at };
                        let id = self.decode(owner,&leaves,range.clone(),selected.clone())?;
                        if expr.is_root() { inputs.push(id); }
                        else {
                            let split = split::Split::leaf(plan.dtype(),expr);
                            let residual = Residual::new(split,vec![])?;
                            let session = self.l.ctx.session().clone();
                            let recipe = if fallible { residual.packed(session) } else { residual.project(session) };
                            let Work::Eval(_,key,generation) = key else { unreachable!() };
                            let part = Work::Eval(owner.own.node(),key,generation);
                            inputs.push(self.push(part,range.clone(),selected,range.end,vec![id],recipe));
                        }
                    }
                }
                if inputs.len() == 1 { return Ok(Continue(inputs[0])) }
                let recipe = recipes::concatenate(self.l.ctx.session().clone(),expr.dtype().clone());
                let work = if expr.is_root() { Work::Decode(at.own) } else { key };
                return Ok(Continue(self.push(work,span.clone(),under.clone(),span.end,inputs,recipe)))
            }
            Shape::Leaf(_) => {
                let id = self.decode(at,&[(at,plan)],span.clone(),under.clone())?;
                if expr.is_root() { return Ok(Continue(id)) }
                inputs.push(id);
            }
            Shape::Dict { codes:keys,values } => {
                let identity = expr.is_root() || expr.is::<Pack>() && expr.children().iter().all(Expr::is_root);
                if !fallible && !identity
                    && let Some((residual,inputs)) = self.gather(col,keys,values,ids,expr,span,under,remaining,advice)? {
                    let recipe = residual.shared_project(self.l.ctx.session().clone());
                    return Ok(Continue(self.push(key,span.clone(),under.clone(),span.end,inputs,recipe)))
                }
                let codes = &col.children[0].1;
                let codes = bound!(self.part(codes,ids,&Expr::new_root(codes.plan.dtype().clone()),span,under,remaining,false));
                let table = self.cell(at,values.entries().erase())?;
                let session = self.l.ctx.session().clone();
                let recipe = Box::new(move |input: Inputs<'_,Engine>| {
                    let dict = held(input.values[0])?.downcast::<Dictionary>().map_err(|_| vortex_err!("missing dictionary"))?;
                    let codes = input.values[1].and_then(Value::downcast_ref::<ArrayRef>).ok_or_else(|| vortex_err!("expected codes"))?;
                    let codes = dict.checked(codes.clone(),&mut ExecutionCtx::new(session.clone()))?;
                    Ok(array_step(dict.select(codes)?))
                });
                let id = self.push(Work::Decode(at.own),span.clone(),under.clone(),span.end,vec![table,codes],recipe);
                if expr.is_root() { return Ok(Continue(id)) }
                inputs.push(id);
            }
            Shape::Validity {child,valid} if !child.dtype().is_struct() => {
                let values = bound!(self.part(col.child(0)?,ids,&Expr::new_root(child.dtype().clone()),span,under,remaining,false));
                let flags = bound!(self.part(col.child(1)?,ids,&Expr::new_root(valid.dtype().clone()),span,under,remaining,false));
                let session = self.l.ctx.session().clone();
                let recipe = Box::new(move |input: Inputs<'_,Engine>| {
                    let array = |i:usize| input.values[i].and_then(Value::downcast_ref::<ArrayRef>).cloned()
                        .ok_or_else(|| vortex_err!("missing validity input"));
                    Ok(array_step(ColumnPlan::mask(array(0)?,array(1)?,&mut ExecutionCtx::new(session.clone()))?))
                });
                let id = self.push(Work::Decode(at.own),span.clone(),under.clone(),span.end,vec![values,flags],recipe);
                if expr.is_root() { return Ok(Continue(id)) }
                inputs.push(id);
            }
            Shape::Struct { .. } | Shape::Validity { .. } => {
                let split = ids.split(split::Node::Struct,plan.dtype(),expr,&|_| true)?;
                for p in &split.parts {
                    let child = match p.child {
                        Child::Validity => col.child(1)?,
                        Child::Field(i) => {
                            let values = if matches!(plan.shape(),Shape::Validity { .. }) { col.child(0)? } else { col };
                            if !matches!(values.plan.shape(),Shape::Struct { .. }) {
                                // Carry this one field through the physical chunks.
                                let dtype = values.plan.dtype();
                                let name = dtype.as_struct_fields().names()[i].clone();
                                let field = substitute(&p.expr,get_item(name,root()).bind(dtype)?)?;
                                inputs.push(bound!(self.part(values,ids,&field,span,under,remaining,fallible)));
                                widths.push(1);
                                continue
                            }
                            values.child(i)?
                        }
                        _ => vortex_bail!("unexpected struct child"),
                    };
                    inputs.push(bound!(self.bound_part(child,ids,&p.expr,Some(p.id),span,under,remaining,!DictPushdownCompiler::is_infallible_expr(&p.expr),None)));
                    widths.push(1);
                }
                structure = Some(split);
            }
            // The root gate cannot know which pages of a list will be
            // selected. Bind a late description once that selection exists.
            Shape::Packed(cell) | Shape::Unopened(cell) if at.reach.is_some() => {
                let id = self.discover(at,cell.erase())?;
                let Some(value) = self.slots.value(id) else { return Ok(Break(vec![(id,None)])) };
                let plan = held(Some(value))?.downcast::<Arc<ColumnPlan>>()
                    .map_err(|_| vortex_err!("expected element column"))?;
                let mut child = col.opened(plan.as_ref().clone())?;
                return self.child_part(&mut child,ids,expr,under)
            }
            _ => vortex_bail!("column must be described before evaluating a part"),
        }
        let split = structure.unwrap_or_else(|| split::Split::leaf(plan.dtype(),expr));
        let part = Residual::new(split,widths)?;
        let session = self.l.ctx.session().clone();
        let recipe = if fallible { part.packed(session) } else { part.project(session) };
        Ok(Continue(self.push(key,span.clone(),under.clone(),span.end,inputs,recipe)))
    }

    // A filter can consume the gather as a
    // mask, whereas a projected expression needs the encoded array.
    fn gather(&mut self,col:&Placed<false>,keys:&ColumnPlan,values:&Arc<ColumnPlan>,ids:&mut Expressions,
              expr:&Expr,span:&Range<u64>,under:&Rows,remaining:u64,
              advice:Option<(ConditionId,Generation)>) -> VortexResult<Option<(Arc<Residual>,Vec<Id>)>> {
        let Some(entries) = self.slots.entries(values) else { return Ok(None) };
        if entries == 0 { return Ok(None) }
        let cell = values.entries().erase();
        // Element rows become known only after resolving their mapping.
        // Compare table evaluation with the exact selected expression here.
        if col.at.reach.is_some() && let Some(field) = &col.path {
            let mut offer = Candidate::offer(&col.at,field,cell.clone(),Kind::Dictionary,vec![],
                Some((col.child(0)?.plan.clone(),values.clone())));
            offer.goal = Goal::Elements;
            if self.element_goal(col,under.as_set(),vec![offer]).is_some() {
                let program = self.l.dictionary_split(ids,keys.dtype(),values.dtype(),expr)?;
                for part in program.split.parts.iter().filter(|p| p.child == Child::Values) {
                    self.table(&col.at,values,part)?;
                }
            }
        }
        // The chosen row test already needs these bytes. Compare the
        // cost of testing entries and gathering against testing survivors.
        // The next heap generation may invalidate the entire table.
        if let Some((id,generation)) = advice {
            let rate = self.view.as_ref().and_then(|(_,book,_)|
                book.filter(Goal::Advice(id),generation.0).0).unwrap_or(3.);
            if !Lattice::share(under.count(),entries,rate,1.) { return Ok(None) }
        }
        let value = if advice.is_some() { self.cell(&col.at,cell)? }
            else if let Some(value) = self.slots.cell_slot(&cell) { value }
            else { return Ok(None) };
        let program = self.l.dictionary_split(ids,keys.dtype(),values.dtype(),expr)?;
        let split = &program.split;
        let (domain,end) = self.slots.table_domain(value,&col.at,values,entries)?;
        if split.parts.is_empty() || !split.parts.iter().all(|p|
            DictPushdownCompiler::is_infallible_expr(&p.expr)) { return Ok(None) }
        if advice.is_some() && !matches!(split.inputs.as_slice(),[split::Input::Gather { .. }]) {
            return Ok(None)
        }
        let mut inputs = Vec::with_capacity(split.parts.len());
        let mut widths = vec![];
        for p in &split.parts {
            if p.child == Child::Codes {
                let codes = self.part(col.child(0)?,ids,&p.expr,span,under,remaining,false)?;
                let Some(codes) = codes.continue_value() else { return Ok(None) };
                if entries > 65536 { widths.push(1); }
                inputs.push(codes);
            } else {
                let start = inputs.len();
                if let Some((id,generation)) = advice {
                    let work = Work::Eval(domain.own.node(),self.l.tests[id.0 as usize].0,generation);
                    inputs.extend(self.entry_parts(work,value,end,entries,p));
                } else {
                    let work = Work::Eval(domain.own.node(),ExprId((2*p.id.0).try_into()?),Generation(0));
                    for range in entry_ranges(entries) {
                        let Some(id) = self.find(&work,&range,&Rows::all(range.clone())) else { return Ok(None) };
                        inputs.push(id);
                    }
                }
                if entries > 65536 { widths.push(inputs.len()-start); }
            }
        }
        let program = if widths.is_empty() { program }
            else { Arc::new(Residual::new(split.clone(),widths)?) };
        Ok(Some((program,inputs)))
    }

    pub fn table(&mut self, at: &Frame, values: &Arc<ColumnPlan>, part: &split::Part) -> VortexResult<(Id,Vec<Id>)> {
        let value = self.cell(at,values.entries().erase())?;
        let entries = self.slots.entries(values).ok_or_else(|| vortex_err!("missing dictionary size"))?;
        let (domain,end) = self.slots.table_domain(value,at,values,entries)?;
        let key = Work::Eval(domain.own.node(),ExprId((2*part.id.0).try_into()?),Generation(0));
        Ok((value,self.entry_parts(key,value,end,entries,part)))
    }

    fn entry_parts(&mut self,key:Work,value:Id,end:u64,entries:u64,part:&split::Part) -> Vec<Id> {
        let mut parts = vec![];
        for range in entry_ranges(entries) {
            let recipe = recipes::entries(self.l.ctx.session().clone(),part.expr.clone());
            parts.push(self.push(key,range.clone(),Rows::all(range),end,vec![value],recipe));
        }
        parts
    }
}

fn entry_ranges(entries:u64) -> impl Iterator<Item=Range<u64>> {
    (0..entries).step_by(65536).map(move |start| start..entries.min(start.saturating_add(65536)))
}

fn substitute(expr:&Expr, value:Expr) -> VortexResult<Expr> {
    Ok(expr.clone().transform_down(|e| Ok(if e.is_root() {
        Transformed { value:value.clone(), order:TraversalOrder::Skip, changed:true }
    } else { Transformed::no(e) }))?.into_inner())
}

impl Expressions {
    pub(super) fn demands(&mut self,goal:Option<ConditionId>,dtype:&DType,expr:&Expr,
        prefix:&mut Vec<scandal::FieldOrdinal>,out:&mut Vec<(Option<ConditionId>,Path,Expr,split::Part)>) -> VortexResult<()> {
        if !expr.contains::<IsNull>()? && !expr.contains::<IsNotNull>()? { return Ok(()) }
        let split = self.split(split::Node::Struct,dtype,expr,&|_| true)?;
        for p in &split.parts {
            let Child::Field(i) = p.child else { continue };
            if split.parts.iter().any(|other| other.child == p.child && other.id != p.id) { continue }
            prefix.push(scandal::FieldOrdinal(i));
            let dtype = dtype.as_struct_fields().field_by_index(i).unwrap();
            if let Some(flags) = self.flags(&p.expr)? {
                out.push((goal,Path::from(prefix.as_slice()),p.expr.clone(),flags));
            } else if dtype.is_struct() {
                self.demands(goal,&dtype,&p.expr,prefix,out)?;
            }
            prefix.pop();
        }
        Ok(())
    }
}
