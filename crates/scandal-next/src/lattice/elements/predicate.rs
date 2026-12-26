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
                map:Arc<Elements>,dtype:DType,span:&Range<u64>,parents:&Rows) -> VortexResult<Lower> {
        let witness = reduce == Reduction::Any;
        let key = col.at.evaluation(part.id.0,if witness { ANY } else { ALL })?;
        if let Some(id) = self.find(&key,span,parents) { return Ok(Continue(id)) }
        let (hits,nulls) = bound!(self.probe_elements(col,ids,&part.expr,&map,Some(witness),u64::MAX));
        let recipe = Box::new(move |_:Inputs<'_,Engine>| {
            let values = map.spans().map(|list| {
                list.length()?;
                if hits.overlaps_range(list.elements()) { Some(witness) }
                else if nulls.overlaps_range(list.elements()) { None }
                else { Some(!witness) }
            });
            Ok(array_step(BoolArray::from_iter(values).into_array().cast(dtype.clone())?))
        });
        Ok(Continue(self.push(key,span.clone(),parents.clone(),col.reach.end,vec![],recipe)))
    }

    // For an expansion every passing occurrence matters. For a quantifier
    // remove the whole range of a parent as soon as it has a witness.
    pub(super) fn probe_elements(&mut self,col:&mut Placed<false>,ids:&mut Expressions,expr:&Expr,
        map:&Elements,witness:Option<bool>,limit:u64) -> VortexResult<Lower<(RowSet,RowSet)>> {
        let target = witness.unwrap_or(true);
        let mut hits = RowSet::empty();
        let mut nulls = RowSet::empty();
        let mut open = map.rows().clone();
        if open.is_empty() { return Ok(Continue((hits,nulls))) }
        let path = Path::from(&[][..]);
        col.path = Some(path.clone());
        self.slots.hold(&col.at,col.plan.held());
        let mut offers = vec![];
        self.l.collect(&col.at,&col.plan,Some(&path),&mut offers);
        let span = col.at.rows.clone();
        let field = DictPushdownCompiler::rewrite_single_column(expr).map(|(f,_)| f);
        let needed = |p:&Path| p.first().is_none_or(|&i| field.is_none_or(|f| f == i));
        col.visit(self.l,&needed,span.clone(),&|r| open.first_at_or_after(r),self.slots,&mut offers)?;
        if !offers.is_empty() {
            let dt = DType::Struct(StructFields::new(["element"].into_iter().collect(),
                vec![col.plan.dtype().clone()]),Nullability::NonNullable);
            let field = vortex_expr::col("element").bind(&dt)?;
            let bound = expr.clone().transform_down(|e| Ok(if e.is_root() {
                Transformed { value:field.clone(),order:TraversalOrder::Skip,changed:true }
            } else { Transformed::no(e) }))?.into_inner();
            let conditions = Conditions::compile(&dt,Some(&bound),&[],&self.l.session)?;
            let mut ctx = ExecutionCtx::new(self.l.session.clone());
            let mut cold = vec![];
            for mut offer in offers {
                if offer.kind != Some(Kind::ColumnZones) || !open.overlaps_range(offer.span.clone())
                    || conditions.len() != 1 { continue }
                offer.goal = Goal::Elements;
                let (at,field,cell,_) = &*offer.dependencies[0];
                let condition = conditions.get(ConditionId(0));
                let Some(path) = condition.fields().find(|p| p[0] == FieldOrdinal(0) && p[1..] == field[..])
                    else { continue };
                let table = if let Some(value) = cell.ready() { value } else {
                    let Some(id) = self.slots.cell_slot(cell) else {
                        cold.push(offer);
                        continue
                    };
                    if self.slots.failures.contains(&id) { continue }
                    if self.slots.value(id).is_none() { return Ok(Break((id,offer.kind))) }
                    let Ok(value) = held(self.slots.value(id)) else { continue };
                    value
                };
                let Some(table) = table.downcast_ref::<ZoneTable>() else { continue };
                if table.row_ends().last().copied() != Some(at.rows.end-at.rows.start) { continue }
                let Ok(proof) = condition.prove(at.rows.clone(),&[(path,table)],&mut ctx)
                    else { continue };
                let before = open.len();
                // A rejected predicate can still be UNKNOWN. Such a row
                // can leave an expansion, but cannot certify false in ALL.
                let rejected = if witness.is_none() || !expr.dtype().is_nullable() { proof.reject }
                    else { RowSet::empty() };
                let proved = if target { &proof.accept } else { &rejected };
                hits = hits.union(&open.intersect(proved));
                open = open.difference(&proof.accept).difference(&rejected);
                if let Some((_,_,feedback)) = &mut self.view {
                    feedback.push(crate::lattice::Sample::Evidence((Goal::Elements,0),field.clone(),Kind::ColumnZones,before,before-open.len()));
                }
            }
            if witness.is_some() && !hits.is_empty() {
                let undecided = RowSet::from_ranges(map.spans().filter(|l| !hits.overlaps_range(l.elements())).map(|l| l.elements()));
                open = open.intersect(&undecided);
            }
            if let Some(mut step) = self.element_goal(col,&open,cold) {
                return Ok(Break((step.bind(self,ids)?,step.kind)))
            }
        }
        let ends = match col.plan.shape() {
            Shape::Concat { row_ends,.. } => row_ends.as_ref(),
            _ => std::slice::from_ref(&span.end),
        };
        let mut start = 0;
        for &end in ends {
            let range = start..end;
            start = end;
            if !open.overlaps_range(range.clone()) { continue }
            if witness.is_none() && hits.intersect(&RowSet::from_range(0..range.start)).len() >= limit { break }
            let mut selected = open.intersect(&RowSet::from_range(range));
            if witness.is_some() && !hits.is_empty() {
                let undecided = RowSet::from_ranges(map.spans().filter(|l| !hits.overlaps_range(l.elements())).map(|l| l.elements()));
                selected = selected.intersect(&undecided);
            }
            if selected.is_empty() { continue }
            let under = Rows::from(selected);
            let key = col.at.evaluation(ids.intern(expr).0,TEST)?;
            let id = if let Some(id) = self.find(&key,&span,&under) { id } else {
                let id = bound!(self.part(col,ids,expr,&span,&under,under.count(),false));
                let session = self.l.session.clone();
                self.push(key,span.clone(),under.clone(),col.reach.end,vec![id],Box::new(move |input| {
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
            let Some(value) = self.slots.value(id) else { return Ok(Break((id,None))) };
            let (yes,unknown) = value.downcast_ref::<(RowSet,RowSet)>().ok_or_else(|| vortex_err!("expected element test"))?;
            hits = if target { hits.union(yes) } else { hits.union(&under.as_set().difference(yes).difference(unknown)) };
            nulls = nulls.union(unknown);
        }
        Ok(Continue((hits,nulls)))
    }
}
