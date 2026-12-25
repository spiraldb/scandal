//! The scan's choices. No owner, worker, request queue, or clock.
mod ledger;
mod parts;
mod region;
use region::slots;
#[cfg(test)]
mod tests;

use std::ops::Range;
use std::sync::Arc;

use scandal::compile::DictPushdownCompiler;
use scandal::kernel::RowSet;
use scandal_next_core::seam::{Ask, Decl, Frontier, Generation, Made, Node, Region, Selection, Value, Work};
use vortex_array::arrays::BoolArray;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::ExecutionCtx;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_mask::Mask;
use vortex_session::VortexSession;

use crate::condition::{ConditionId, Dictionary, Runs, ZoneTable};
use crate::evidence::Trial;
use crate::ledger::{Kind, Ledger};
use crate::link::{Estimate,Link};
use crate::plan::{Plan,Shape};
use crate::query::{BoundQuery,Output};
use crate::scan;
use crate::selection::Rows;
use crate::split;
use ledger::{Choice,Evidence};
use slots::{Id,Place,Slots,held};

pub use region::Facts;
pub use crate::recipes::{Engine,Bytes};
pub use scandal_next_core::seam::{Source,serial::Serial};

/// Keep the row list on this side of the seam until the host switch.
pub struct Query {
    pub scan: scan::Query,
    pub rows: Option<Rows>,
}

pub struct Lattice {
    root: Arc<Node>,
    plan: Arc<Plan>,
    query: BoundQuery,
    rows: Option<Rows>,
    limit: u64,
    session: VortexSession,
    ledger: Ledger,
    pub link: Link,
    pub batch: u64,
    pub sources: Vec<Source>,
}

enum Round {
    Describe(Id),
    Entries,
    Delete(Id),
    Field(usize,Decl,Id),
    Evidence {
        sources: Vec<(Evidence, Id, Vec<Id>, Generation)>,
        trials: Vec<(ConditionId, Trial)>,
    },
    Exact(ConditionId,Generation,Id,Rows),
    Emit(Id,Rows),
}

impl Frontier<Engine> for Lattice {
    type Facts = Facts;

    fn open(&self) -> (Range<u64>, Facts) {
        let span = 0..self.plan.rows();
        (span.clone(),Facts::new(self,span))
    }

    fn split(&self, region: &Region, f: Facts, at: u64) -> (Facts,Facts) {
        f.cut(at,region.rows.end)
    }

    fn next(&self, region: &Region, f: &mut Facts, made: &[Made<'_, Engine>]) -> Ask<Engine> {
        if let Some(ask) = f.slots.receive(made) { return ask }
        match self.advance(region,f) {
            Ok(ask) => ask,
            Err(error) => {
                // The seam carries a frontier error only through a failed slot.
                f.slots.discard_layout();
                let mut layout = f.slots.layout(self,region.rows.start);
                let rows = Rows::all(region.rows.clone());
                let id = layout.push(Work::Emit,region.rows.clone(),rows.clone(),region.rows.end,vec![],
                    Arc::new(move |_| Err(error.clone())));
                f.round = Some(Round::Emit(id,rows));
                layout.enter().unwrap()
            }
        }
    }
}

impl Lattice {
    pub fn new(name: impl Into<Arc<[u8]>>, plan: Arc<Plan>, query: Query, session: VortexSession) -> VortexResult<Self> {
        let (bound,limit) = BoundQuery::bind(plan.dtype(),query.scan,vec![],&session)?;
        vortex_ensure!(!bound.expands(),"the keyed frontier needs an unnest recipe");
        let local = scan::LinkEstimate::LOCAL_DISK;
        let link = Link::new(Estimate { latency_ns: local.latency_ns, bytes_per_s: local.bytes_per_s });
        Ok(Self { root: Arc::new(Node::root(name)),plan,query: bound,rows: query.rows,limit,session,
            ledger: Ledger::default(),link,batch: crate::policy::BATCH_ROWS,sources: vec![] })
    }

    fn advance(&self, r: &Region, f: &mut Facts) -> VortexResult<Ask<Engine>> {
        let start = r.rows.start;
        let mut ctx = ExecutionCtx::new(self.session.clone());
        loop {
            if let Some(round) = f.round.take() {
                if let Some(id) = f.slots.failure.take() && !matches!(round,Round::Evidence { .. }) {
                    return Ok(Ask::Close(Rows::empty(),Some(id)))
                }
                self.learn(f,round,start,&mut ctx)?;
            }
            if let Some((rows,emit)) = &f.closed {
                return Ok(if f.end < r.rows.end { Ask::Cut(f.end) } else { Ask::Close(rows.clone(),*emit) })
            }
            let generations: Vec<_> = self.query.conditions.iter().filter(|c| c.is_advice())
                .map(|c| Generation(c.generation())).collect();
            if f.generations != generations {
                f.generations = generations;
                f.rows.tighten(&self.query.conditions,&mut ctx);
            }
            if f.limit == 0 || !f.rows.overlaps(&r.rows) { return Ok(Ask::Close(Rows::empty(),None)) }
            let group = f.path.last_mut().unwrap();
            let at = group.at.clone();
            let plan = group.plan.clone();
            f.end = f.end.min(at.rows.end);
            if !f.rows.overlaps(&(start..f.end)) {
                f.closed = Some((Rows::empty(),None));
                continue
            }
            if let Shape::Struct { deletes: Some(d), .. } = plan.shape() && !group.visible
                && let Some(rows) = d.resident() {
                let gone = crate::region::root_rows(rows,at.rows.start,&at.rows)?;
                f.rows.settle(at.rows,None,&gone,&RowSet::empty());
                group.visible = true;
                continue
            }
            if matches!(plan.shape(),Shape::Struct { .. }) {
                group.fields(self,&mut f.slots,&mut f.sources)?;
                f.end = f.end.min(group.boundary(&f.rows,start,self.batch.max(1)));
            }
            let span = start..f.end;
            if !f.rows.overlaps(&span) {
                f.closed = Some((Rows::empty(),None));
                continue
            }
            for (i,col) in &mut group.columns {
                if self.query.conditions.iter().any(|c| c.fields().any(|p| p[0].0 == *i) && f.rows.lacks(span.clone(),&c.id())) {
                    col.visit(self,*i,span.clone(),&|r| f.rows.next_row(r),&mut f.slots,&mut f.sources)?;
                }
            }
            let choice = self.choose(f,span.clone());
            let mut lay = f.slots.layout(self,start);
            let group = f.path.last_mut().unwrap();
            f.round = Some(match (choice,plan.shape()) {
                (Choice::Evidence(indices),_) => {
                    let first = &f.sources[indices[0]];
                    let kind = if indices.len() > 1 { Kind::Joint } else { first.kind };
                    let trials = first.targets.iter().copied().map(|id| {
                        let c = self.query.conditions.get(id);
                        let open = f.rows.undecided(first.at.rows.clone(),id);
                        (id, Trial::new(c,&first.field,kind,open))
                    }).collect();
                    let mut buys = vec![];
                    for i in indices.into_iter().rev() {
                        let source = f.sources.remove(i);
                        let c = self.query.conditions.get(source.targets[0]);
                        let (id,parts) = if let Some((codes,values)) = &source.dict {
                            let (_,expr) = DictPushdownCompiler::rewrite_single_column(c.expr()).ok_or_else(|| vortex_err!("missing dictionary expression"))?;
                            let shape = split::Node::Dict { codes: codes.dtype(), values: values.dtype(), entries: values.rows() };
                            let split = f.expressions.split(shape,&c.fields[0].dtype,&expr,&|_| true)?;
                            let part = split.parts.iter().find(|p| p.child == split::Child::Values).ok_or_else(|| vortex_err!("no values part"))?;
                            lay.table(&source.at,values,&part.expr,&mut f.expressions)?
                        } else { (lay.cell(&source.at,source.cell.clone())?,vec![]) };
                        buys.push((source,id,parts,Generation(c.generation())));
                    }
                    Round::Evidence { sources: buys, trials }
                }
                (_,Shape::Concat { row_ends,.. }) => {
                    let first = f.rows.next_row(start).unwrap();
                    let i = row_ends.partition_point(|&end| at.rows.start+end <= first);
                    let base = at.rows.start + if i == 0 { 0 } else { row_ends[i-1] };
                    let end = at.rows.start+row_ends[i];
                    if start < base { f.end = base; f.closed = Some((Rows::empty(),None)); continue }
                    if end < r.rows.end && self.limit == u64::MAX && plan.held().is_empty() && f.sources.is_empty() {
                        return Ok(Ask::Cut(end))
                    }
                    f.visit(self,at.child(i,base..end)?,plan.get(i)?);
                    continue
                }
                (_,Shape::Unopened(cell)) => Round::Describe(lay.cell(&at,cell.erase())?),
                (_,Shape::Struct { deletes: Some(d), .. }) if !group.visible => Round::Delete(lay.cell(&at,d.erase())?),
                (choice,Shape::Struct { .. }) => {
                    let condition = match choice {
                        Choice::Exact(id) => Some(id),
                        Choice::Covered => None,
                        _ => unreachable!(),
                    };
                    let under = Rows::from(f.rows.view(span.clone()).selected(condition));
                    let under = if condition.is_none() { under.first(f.limit) } else { under };
                    let needed = |i: usize| match condition {
                        Some(id) => self.query.conditions.get(id).fields().any(|p| p[0].0 == i),
                        None => self.query.columns[..self.query.projected].iter().any(|f| f.path[0].0 == i),
                    };
                    if condition.is_none() {
                        for (i,col) in &mut group.columns {
                            if needed(*i) {
                                col.visit(self,*i,span.clone(),&|r| under.as_set().first_at_or_after(r),lay.book,&mut f.sources)?;
                            }
                        }
                    }
                    let gate = group.columns.iter().filter(|(i,_)| needed(*i))
                        .find_map(|(i,col)| col.gate(&under,lay.book).map(|gate| (*i,gate)));
                    if let Some((i,(place,cell,entries))) = gate {
                        let id = lay.cell(place,cell)?;
                        if entries { Round::Entries } else { Round::Field(i,place.own.clone(),id) }
                    } else {
                        let id = lay.expression(group,&mut f.expressions,&f.rows,span,under.clone(),condition)?;
                        match condition {
                            Some(c) => Round::Exact(c,Generation(self.query.conditions.get(c).generation()),id,under),
                            None => Round::Emit(id,under),
                        }
                    }
                }
                _ => vortex_bail!("expected a group of columns"),
            });
            if let Some(ask) = lay.enter() { return Ok(ask) }
        }
    }

    fn learn(&self, f: &mut Facts, round: Round, start: u64, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        let group = f.path.last_mut().unwrap();
        let value = |id| held(f.slots.value(id));
        match round {
            Round::Entries => {}
            Round::Describe(id) => {
                let plan = value(id)?.downcast::<Arc<Plan>>().map_err(|_| vortex_err!("expected plan"))?;
                let plan = group.plan.refined(plan.as_ref().clone())?;
                let base = group.at.rows.start;
                let end = base+plan.rows();
                f.rows.settle(end..group.at.rows.end,None,&RowSet::from_range(end..group.at.rows.end),&RowSet::empty());
                if end > start {
                    let at = group.at.child(0,base..end)?;
                    f.visit(self,at,plan);
                }
            }
            Round::Field(index,decl,id) => {
                let plan = value(id)?.downcast::<Arc<Plan<false>>>().map_err(|_| vortex_err!("expected column"))?;
                let (_,col) = group.columns.iter_mut().find(|(i,_)| *i == index).unwrap();
                let col = col.find(&decl).unwrap();
                col.plan = col.plan.refined(plan.as_ref().clone())?;
                col.at = col.at.child(0,col.at.rows.clone())?;
                f.slots.hold(&col.at,col.plan.held());
                self.collect(&col.at,&col.plan,Some(index),&mut f.sources);
            }
            Round::Delete(id) => {
                let deleted = value(id)?.downcast::<RowSet>().map_err(|_| vortex_err!("expected deletes"))?;
                let span = group.at.rows.clone();
                let gone = crate::region::root_rows(&deleted,span.start,&span)?;
                f.rows.settle(span,None,&gone,&RowSet::empty());
                group.visible = true;
            }
            Round::Exact(c,g,id,under) => {
                let pass = f.slots.value(id).and_then(Value::downcast_ref::<Rows>).ok_or_else(|| vortex_err!("expected survivors"))?;
                vortex_ensure!(pass.as_set().difference(under.as_set()).is_empty(),"filter added rows");
                f.rows.settle(start..f.end,Some(c),under.as_set(),pass.as_set());
                self.ledger.filtered((c,g.0),under.count(),under.count()-pass.count(),f.slots.ns);
            }
            Round::Evidence { sources, mut trials } => {
                for (s,id,parts,g) in sources {
                    let Ok(v) = value(id) else { continue };
                    if s.kind == Kind::Refinement {
                        let index = s.field[0].0;
                        f.sources.retain(|other| other.kind != Kind::Refinement || other.field[0].0 != index);
                        if v.is::<Arc<Plan<false>>>() {
                            self.learn(f,Round::Field(index,s.at.own,id),start,ctx)?;
                        }
                        return Ok(())
                    }
                    let span = s.at.rows.clone();
                    let c = self.query.conditions.get(s.targets[0]);
                    let runs = if let Some(table) = v.downcast_ref::<ZoneTable>() {
                        if !table.covers(span.end-span.start) || !c.dtype(&s.field).is_some_and(|d| d.eq_ignore_nullability(table.dtype())) { continue }
                        let Ok(runs) = Runs::zones(s.field.clone(),span.start,table,ctx) else { continue };
                        runs
                    } else {
                        let Some(dict) = v.downcast_ref::<Dictionary>() else { continue };
                        let mut hits = vec![];
                        for key in parts {
                            let Some(array) = f.slots.value(key).and_then(crate::recipes::entry_array) else { break };
                            hits.extend(array.clone().execute::<BoolArray>(ctx)?.to_mask_fill_null_false(ctx)?.iter());
                        }
                        if hits.len() != dict.array.len() { continue }
                        let dict = Dictionary::keyed(dict.array.clone(),c.id(),g.0,Mask::from_iter(hits),ctx)?;
                        Runs::values(s.field.clone(),span.end,dict)
                    };
                    for (id,_,decided) in f.rows.learn(span,&runs,None,&self.query.conditions,ctx) {
                        if let Some((_,trial)) = trials.iter_mut().find(|(target,_)| *target == id) {
                            trial.decided += decided;
                        }
                    }
                }
                for (_,trial) in trials { trial.record(&self.ledger); }
            }
            Round::Emit(id,under) => f.closed = Some((under,Some(id))),
        }
        Ok(())
    }
}
