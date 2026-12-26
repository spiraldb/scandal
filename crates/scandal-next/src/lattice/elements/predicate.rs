//! A witness settles one parent. A page boundary never settles a parent
//! unless all of that parent's other elements have also been decided.
use super::*;
use crate::condition::Conditions;
use crate::ledger::Kind;
use scandal::FieldOrdinal;
use vortex_array::dtype::{Nullability,StructFields};
use vortex_expr::traversal::{NodeExt,Transformed,TraversalOrder};

impl Layout<'_> {
    pub(super) fn quantify(&mut self,col:&mut Placed<false>,ids:&mut Expressions,part:&Part,reduce:Reduction,
                mapping:Id,map:Arc<Elements>,dtype:DType,span:&Range<u64>,parents:&Rows) -> VortexResult<Lower> {
        let witness = reduce == Reduction::Any;
        let key = col.at.evaluation(part.id.0,if witness { ANY } else { ALL })?;
        if let Some(id) = self.find(&key,span,parents) { return Ok(Continue(id)) }
        let (hits,nulls) = bound!(self.probe_elements(col,ids,&part.expr,mapping,&map,Some(witness),u64::MAX,
            |_,_,_,pass,unknown| Ok(Continue((pass,unknown)))));
        let recipe = Box::new(move |_:Inputs<'_,Engine>| {
            let values = map.spans().map(|list| {
                list.length()?;
                reduce.finish(hits.overlaps_range(list.elements()),nulls.overlaps_range(list.elements()))
            });
            Ok(array_step(BoolArray::from_iter(values).into_array().cast(dtype.clone())?))
        });
        Ok(Continue(self.push(key,span.clone(),parents.clone(),col.reach.end,vec![],recipe)))
    }

    pub(super) fn probe_elements<T>(&mut self,col:&Placed<false>,ids:&mut Expressions,expr:&Expr,
        mapping:Id,map:&Elements,witness:Option<bool>,limit:u64,
        finish:impl FnOnce(&mut Self,&mut Expressions,&mut Placed<false>,RowSet,RowSet) -> VortexResult<Lower<T>>)
        -> VortexResult<Lower<T>> {
        let result = match witness { None => TEST, Some(true) => ANY, Some(false) => ALL };
        let key = (mapping,col.at.evaluation(ids.intern(expr).0,result)?);
        let mut walk = match self.slots.elements.remove(&key) {
            Some(walk) => walk,
            None => Walk::new(self,col.clone(),expr,map)?,
        };
        let result = match walk.advance(self,ids,expr,map,witness,limit)? {
            Break(wait) => Break(wait),
            Continue((pass,unknown)) => finish(self,ids,&mut walk.col,pass,unknown)?,
        };
        // Projection may wait again after its filter. Retain the same
        // placement for projected fields, including overlapping views.
        if result.is_break() { self.slots.elements.insert(key,walk); }
        Ok(result)
    }
}

// The mapping slot identifies the selected parents. A wait never
// invalidates the current page or the facts learned on earlier pages.
#[derive(Clone)]
pub(in crate::lattice) struct Walk {
    col: Placed<false>,
    conditions: Arc<Conditions>,
    offers: Vec<Candidate>,
    rows: crate::region::Rows,
    next: u64,
    passed: u64,
    // Parent ranges in descending start order, consumed from the back.
    parents: Vec<Range<u64>>,
}

impl Walk {
    fn new(lay:&mut Layout<'_>,mut col:Placed<false>,expr:&Expr,map:&Elements) -> VortexResult<Self> {
        let path = Path::from(&[][..]);
        col.path = Some(path.clone());
        lay.slots.hold(&col.at,col.plan.held());
        let mut offers = vec![];
        lay.l.collect(&col.at,&col.plan,Some(&path),&mut offers);
        let dt = DType::Struct(StructFields::new(["element"].into_iter().collect(),
            vec![col.plan.dtype().clone()]),Nullability::NonNullable);
        let field = vortex_expr::col("element").bind(&dt)?;
        let bound = expr.clone().transform_down(|e| Ok(if e.is_root() {
            Transformed { value:field.clone(),order:TraversalOrder::Skip,changed:true }
        } else { Transformed::no(e) }))?.into_inner();
        let conditions = Arc::new(Conditions::compile(&dt,Some(&bound),&[],&lay.l.session)?);
        let mut rows = crate::region::Rows::new(col.at.rows.clone());
        rows.keep(map.rows());
        Ok(Self { col,conditions,offers,rows,next:0,passed:0,parents:vec![] })
    }

    fn advance(&mut self,lay:&mut Layout<'_>,ids:&mut Expressions,expr:&Expr,map:&Elements,
        witness:Option<bool>,limit:u64) -> VortexResult<Lower<(RowSet,RowSet)>> {
        let target = witness.unwrap_or(true);
        let test = ConditionId(0);
        let field = DictPushdownCompiler::rewrite_single_column(expr).map(|(f,_)| f);
        let needed = |p:&Path| p.first().is_none_or(|&i| field.is_none_or(|f| f == i));
        while self.passed < limit && let Some(row) = self.rows.next_row(self.next) {
            let (page,end) = if let Shape::Concat { row_ends,.. } = self.col.plan.shape() {
                let i = row_ends.partition_point(|&end| end <= row);
                (Some(i),row_ends[i])
            } else { (None,self.col.at.rows.end) };
            let span = self.next..end;
            let selected = self.rows.selected_in(span.clone(),None);
            self.col.visit(lay.l,&needed,span.clone(),&|r| selected.first_at_or_after(r),lay.slots,&mut self.offers)?;
            let col = if let Some(i) = page { self.col.child(i)? } else { &self.col };
            let mut facts = self.rows.view(span.clone());
            let mut cold = vec![];
            let mut ctx = ExecutionCtx::new(lay.l.session.clone());
            if self.conditions.len() == 1 && !self.conditions.get(test).can_fail() {
                for offer in &self.offers {
                    let (at,field,cell,runs) = &*offer.dependencies[0];
                    let Some(path) = self.conditions.get(test).fields().find(|p| p[0] == FieldOrdinal(0) && p[1..] == field[..])
                        else { continue };
                    let value = if let Some(value) = cell.ready() { value } else {
                        let Some(id) = lay.slots.cell_slot(cell) else {
                            let mut option = offer.clone();
                            option.goal = Goal::Elements;
                            cold.push(option);
                            continue
                        };
                        if lay.slots.failures.contains(&id) { continue }
                        if lay.slots.value(id).is_none() { return Ok(Break(vec![(id,offer.kind)])) }
                        let Ok(value) = held(lay.slots.value(id)) else { continue };
                        value
                    };
                    let Ok(table) = value.downcast::<ZoneTable>() else { continue };
                    if !table.covers(at.rows.end-at.rows.start)
                        || self.conditions.get(test).dtype(path) != Some(table.dtype()) { continue }
                    let runs = runs.get_or_init(|| Runs::map(path.clone(),at.rows.start,table,&mut ctx));
                    for (_,n,d) in facts.learn(at.rows.clone(),runs,None,&self.conditions,&mut ctx) {
                        if let Some((_,_,feedback)) = &mut lay.view {
                            feedback.push(crate::lattice::Sample::Evidence((Goal::Elements,0),field.clone(),Kind::ColumnZones,n,d));
                        }
                    }
                }
            }
            let live = facts.selected(None);
            let open = facts.selected(Some(test));
            let accepted = live.difference(&open);
            // Rejection includes UNKNOWN. Only an expansion can discard
            // that distinction when a nullable test has no witness yet.
            let exact = if witness.is_some() && expr.dtype().is_nullable() {
                selected.difference(&accepted)
            } else { open };
            let mut pass = if target { accepted } else { selected.difference(&exact).difference(&accepted) };
            let mut unknown = RowSet::empty();
            if !exact.is_empty() {
                if let Some(mut step) = lay.element_goal(col,&exact,cold) {
                    return Ok(Break(vec![(step.bind(lay,ids)?,step.kind)]))
                }
                let under = Rows::from(exact);
                let key = col.at.evaluation(ids.intern(expr).0,TEST)?;
                let id = if let Some(id) = lay.find(&key,&span,&under) { id } else {
                    let id = bound!(lay.part(col,ids,expr,&span,&under,under.count(),false));
                    let session = lay.l.session.clone();
                    lay.push(key,span.clone(),under.clone(),col.reach.end,vec![id],Box::new(move |input| {
                        let mut ctx = ExecutionCtx::new(session.clone());
                        let a = array(input.values[0])?.clone().execute::<BoolArray>(&mut ctx)?;
                        let trues = a.to_mask_fill_null_false(&mut ctx)?;
                        let valid = a.validity()?.execute_mask(a.len(),&mut ctx)?;
                        let rows = input.under.as_set();
                        let yes = rows.try_intersect_by_rank(&trues)?;
                        let unknown = rows.try_intersect_by_rank(&!&valid)?;
                        Ok(Step::Ready(Value::new((yes,unknown)),a.len().div_ceil(4)))
                    }))
                };
                let Some(value) = lay.slots.value(id) else { return Ok(Break(vec![(id,None)])) };
                let (yes,null) = value.downcast_ref::<(RowSet,RowSet)>().ok_or_else(|| vortex_err!("expected element test"))?;
                if witness.is_some() { unknown = null.clone(); }
                pass = if target { pass.union(yes) } else { pass.union(&under.as_set().difference(yes).difference(null)) };
            }
            self.rows.settle(span.clone(),Some(test),&selected.difference(&unknown),&pass);
            self.passed += pass.len();
            self.next = end;
            self.offers.retain(|s| s.span.end > end);
            if witness.is_some() && let Some(hit) = pass.bounds() && end < self.col.at.rows.end {
                // Every list starting before the last witness is either
                // finished or contains it. For views, the next start may
                // still be in this page. Each parent leaves the walk once.
                if self.parents.is_empty() {
                    self.parents.extend(map.spans().map(|l| l.elements()).filter(|r| !r.is_empty()));
                    self.parents.reverse();
                    if !self.parents.is_sorted_by_key(|r| std::cmp::Reverse(r.start)) {
                        self.parents.sort_unstable_by_key(|r| std::cmp::Reverse(r.start));
                    }
                }
                while self.parents.last().is_some_and(|r| r.start < hit.end || r.end <= end) {
                    self.parents.pop();
                }
                let next = self.parents.last().map_or(self.col.at.rows.end,|r| r.start);
                if next > end {
                    self.rows.settle(end..next,None,&RowSet::from_range(end..next),&RowSet::empty());
                    self.next = next;
                }
            }
        }
        let span = 0..self.next;
        let unknown = self.rows.selected_in(span.clone(),Some(test));
        Ok(Continue((self.rows.selected_in(span,None).difference(&unknown),unknown)))
    }
}
