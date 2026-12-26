//! The scan's choices. No owner, worker, request queue, or clock.
mod aggregate;
mod ledger;
mod parts;
mod rank;
mod region;
use region::slots;
#[cfg(test)]
mod tests;

use std::ops::Range;
use std::sync::Arc;

use scandal::compile::DictPushdownCompiler;
use scandal::kernel::RowSet;
use scandal_next_core::seam::{Ask, Decl, Frontier, Generation, Made, Node, Region, Selection, Value, Work, Standings};
use vortex_array::arrays::BoolArray;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::ExecutionCtx;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_mask::Mask;
use vortex_session::VortexSession;

use crate::condition::{ConditionId, Dictionary, Runs, ZoneTable};
use crate::evidence::Trial;
use crate::fields::Path;
use crate::ledger::{Kind, Ledger};
use crate::plan::{Plan,Shape};
use crate::query::{BoundQuery,Output};
use crate::scan;
use crate::selection::Rows;
use crate::split;
use ledger::{Choice,Evidence};
use slots::{Id,Place,Slots,held};

pub use region::Facts;
pub use crate::recipes::{Engine,Bytes};
pub use crate::seam::Object;
pub use scandal_next_core::seam::serial::Serial;


pub struct Lattice {
    name: Vec<u8>,
    plan: Arc<Plan>,
    query: BoundQuery,
    paths: Vec<(Path,Vec<ConditionId>)>,
    aggregate: Option<aggregate::Aggregate>,
    limit: u64,
    order: Option<(crate::fields::Path,bool)>,
    session: VortexSession,
    ledger: Ledger,
    /// Optional cut target in surviving rows. By default use natural leaf ends.
    pub batch: u64,
    pub sources: Vec<Object>,
}

enum Round {
    Describe(Id),
    Entries,
    Delete(usize,Id,Rows),
    Field(Decl,Id),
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

    fn rank(&self, region: &Region, facts: &Facts) -> u64 {
        self.order.as_ref().map_or(region.rows.start,|(path,desc)| facts.rows.rank(path,*desc,rank::encode))
    }

    fn split(&self, region: &Region, f: Facts, at: u64) -> (Facts,Facts) {
        f.cut(at,region.rows.end)
    }

    fn next(&self, region: &Region, f: &mut Facts, made: &[Made<'_, Engine>], standings: &dyn Standings) -> Ask<Engine> {
        if f.closed.is_none() && let Some(ask) = f.slots.name(self,region.rows.clone()) { return ask }
        if let Some(ask) = f.slots.receive(made) {
            if self.aggregate.is_none() && !self.query.expands() && matches!(ask,Ask::Wait) && matches!(f.round,Some(Round::Emit(..))) && f.end < region.rows.end {
                return Ask::Cut(f.end)
            }
            return ask
        }
        self.advance(region,f,standings).unwrap_or_else(Ask::Fail)
    }
}

impl Lattice {
    pub fn new(name: impl AsRef<[u8]>, plan: Arc<Plan>, mut scan: scan::Query, session: VortexSession) -> VortexResult<Self> {
        let aggregate = aggregate::Aggregate::bind(&mut scan,plan.dtype())?;
        let (bound,limit) = BoundQuery::bind(plan.dtype(),scan,&session)?;
        let conditions = &bound.conditions;
        let ids = conditions.iter().filter(|c| !c.can_fail()).map(|c| c.id());
        let mut paths: Vec<_> = conditions.sources(ids,|_,_| true).into_iter()
            .map(|(path,ids)| (path.clone(),ids.to_vec())).collect();
        if let Some(agg) = &aggregate {
            for field in &bound.columns[..bound.projected] {
                if agg.uses_table(&field.path) && !paths.iter().any(|(p,_)| *p == field.path) {
                    paths.push((field.path.clone(),vec![]));
                }
            }
        }
        Ok(Self { name: name.as_ref().to_vec(),plan,aggregate,query: bound,paths,limit,session,order: None,
            ledger: Ledger::default(),batch: u64::MAX,sources: vec![] })
    }

    /// Prefer the least key (greatest for descending order) on an unordered scan.
    pub fn best_first(&mut self, path: crate::fields::Path, descending: bool) {
        if !self.paths.iter().any(|(p,_)| *p == path) { self.paths.push((path.clone(),vec![])); }
        self.order = Some((path,descending));
    }

    fn advance(&self, r: &Region, f: &mut Facts, standings: &dyn Standings) -> VortexResult<Ask<Engine>> {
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
            let remaining = f.remaining();
            if remaining == 0 || !f.rows.overlaps(&r.rows) {
                if f.answers.through.is_empty() && let Some(agg) = &self.aggregate && agg.scalar() {
                    let mut lay = f.slots.layout(self,start);
                    let id = agg.empty(&mut lay,r.rows.clone());
                    f.round = Some(Round::Emit(id,Rows::empty()));
                    f.end = r.rows.end;
                    return Ok(lay.enter().unwrap())
                }
                return Ok(Ask::Close(Rows::empty(),None))
            }
            if f.unwrap_node(self)? { continue }
            let group = f.path.last_mut().unwrap();
            let at = group.at.clone();
            let plan = group.plan.clone();
            f.end = f.end.min(at.rows.end);
            if !f.rows.overlaps(&(start..f.end)) {
                f.closed = Some((Rows::empty(),None));
                continue
            }
            if matches!(plan.shape(),Shape::Struct { .. }) {
                group.fields(self,&mut f.slots,&mut f.sources)?;
                f.end = f.end.min(group.boundary(self,&f.rows,start,self.batch.max(1)));
            }
            let span = start..f.end;
            if !f.rows.overlaps(&span) {
                f.closed = Some((Rows::empty(),None));
                continue
            }
            for g in &mut f.path {
                if !g.pending.overlaps_range(span.clone()) { continue }
                let pending = &g.pending;
                g.columns[0].1.visit(self,&|_| true,span.clone(),&|r| pending.first_at_or_after(r),
                    &mut f.slots,&mut f.sources)?;
            }
            let covered = f.visible(span.clone()) && plan.is_dense()
                && self.query.conditions.iter().all(|c| c.is_advice() || !f.rows.lacks(span.clone(),&c.id()));
            let uses = |id,path:&crate::fields::Path| self.query.conditions.get(id).input.columns.iter()
                .any(|&i| self.query.columns[i].path.starts_with(path));
            let projected = |path:&crate::fields::Path| self.query.columns[..self.query.projected].iter().any(|f| f.path.starts_with(path));
            let price_output = covered && (self.aggregate.is_some() || self.query.conditions.iter().any(|c| c.is_advice() && c.is_usable()));
            let discover = |path:&crate::fields::Path| price_output && projected(path)
                || self.query.conditions.iter().any(|c| uses(c.id(),path) && f.rows.lacks(span.clone(),&c.id()));
            for (_,col) in &mut f.path.last_mut().unwrap().columns {
                col.visit(self,&discover,span.clone(),&|r| f.rows.next_row(r),&mut f.slots,&mut f.sources)?;
            }
            let mut span = span;
            let reduction = if covered && let Some(agg) = &self.aggregate
                && (agg.scalar() || matches!(plan.shape(),Shape::Struct { .. })) {
                let (end,reduction) = agg.cover(self,f,span.clone(),&mut ctx);
                f.end = end;
                span.end = end;
                if !f.rows.overlaps(&span) { f.closed = Some((Rows::empty(),None)); continue }
                Some((agg,reduction))
            } else { None };
            let choice = self.choose(f,span.clone(),reduction.as_ref(),standings);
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
                        let c = source.targets.first().map(|id| self.query.conditions.get(*id));
                        let (id,parts) = if let Some((codes,values)) = &source.dict {
                            let c = c.unwrap();
                            let (_,expr) = DictPushdownCompiler::rewrite_single_column(c.expr()).ok_or_else(|| vortex_err!("missing dictionary expression"))?;
                            let shape = split::Node::Dict { codes: codes.dtype(), values: values.dtype(), entries: values.rows() };
                            let split = f.expressions.split(shape,&c.fields[0].dtype,&expr,&|_| true)?;
                            let part = split.parts.iter().find(|p| p.child == split::Child::Values).ok_or_else(|| vortex_err!("no values part"))?;
                            lay.table(&source.at,values,&part.expr,&mut f.expressions)?
                        } else { (lay.cell(&source.at,source.cell.clone())?,vec![]) };
                        buys.push((source,id,parts,Generation(c.map_or(0,|c| c.generation()))));
                    }
                    Round::Evidence { sources: buys, trials }
                }
                (Choice::Delete(index),_) => {
                    let g = &f.path[index];
                    let col = &g.columns[0].1;
                    let under = Rows::from(f.rows.view(span.clone()).selected(None).intersect(&g.pending));
                    if under.count() == 0 {
                        // Other evidence rejected every row still missing a flag.
                        f.path[index].pending = g.pending.difference(&RowSet::from_range(span));
                        continue
                    }
                    if let Some((place,cell,_)) = col.gate(&under,lay.slots,&|_| true,false) {
                        Round::Field(place.own,lay.cell(place,cell)?)
                    } else {
                        let root = vortex_array::expr::BoundExpression::new_root(col.plan.dtype().clone());
                        let id = lay.part(col,&mut f.expressions,&root,&span,&under,under.count(),false)?;
                        lay.slots.observe(id);
                        Round::Delete(index,id,under)
                    }
                }
                (Choice::Covered, Shape::Concat { .. }) if reduction.as_ref().is_some_and(|(_,r)| r.complete()) => {
                    let (agg,reduction) = reduction.unwrap();
                    let under = Rows::from(f.rows.view(span.clone()).selected(None));
                    if let aggregate::Reduction::One(_,_,through) = &reduction {
                        f.answers.through.clone_from(through);
                    }
                    let id = lay.aggregate(agg,reduction,group,&mut f.expressions,&f.rows,span,under.clone())?;
                    Round::Emit(id,under)
                }
                (_,Shape::Concat { row_ends,.. }) => {
                    let first = f.rows.next_row(start).unwrap();
                    let i = row_ends.partition_point(|&end| at.rows.start+end <= first);
                    let base = at.rows.start + if i == 0 { 0 } else { row_ends[i-1] };
                    let end = at.rows.start+row_ends[i];
                    if start < base { f.end = base; f.closed = Some((Rows::empty(),None)); continue }
                    if end < r.rows.end && self.aggregate.is_none() && self.limit == u64::MAX && plan.held().is_empty() && f.sources.is_empty() && f.path.iter().all(|g| g.columns.is_empty() && g.plan.held().is_empty()) {
                        return Ok(Ask::Cut(end))
                    }
                    f.visit(self,at.child(i,base..end)?,plan.get(i)?);
                    continue
                }
                (_,Shape::Unopened(cell)) => Round::Describe(lay.cell(&at,cell.erase())?),
                (choice,Shape::Struct { .. }) => {
                    let condition = match choice {
                        Choice::Exact(id) => Some(id),
                        Choice::Covered => None,
                        _ => unreachable!(),
                    };
                    let under = Rows::from(f.rows.view(span.clone()).selected(condition));
                    let under = if condition.is_none() && !self.query.expands() { under.first(remaining) } else { under };
                    let needed = |p:&crate::fields::Path| match condition {
                        Some(id) => uses(id,p),
                        None => projected(p) && reduction.as_ref().is_none_or(|(agg,r)| agg.needed(r,p)),
                    };
                    if condition.is_none() {
                        for (_,col) in &mut group.columns {
                            col.visit(self,&needed,span.clone(),&|r| under.as_set().first_at_or_after(r),lay.slots,&mut f.sources)?;
                        }
                    }
                    // Direct projection needs the dictionary as a dependency.
                    // Its cardinality only matters when choosing an expression split.
                    let size = condition.is_some() || !self.direct();
                    let gate = group.columns.iter().find_map(|(_,col)| col.gate(&under,lay.slots,&needed,size));
                    if let Some((place,cell,entries)) = gate {
                        let id = lay.cell(place,cell)?;
                        if entries { Round::Entries } else { Round::Field(place.own,id) }
                    } else {
                        let id = if let Some((agg,reduction)) = reduction {
                            if let aggregate::Reduction::One(_,_,through) = &reduction {
                                f.answers.through.clone_from(through);
                            }
                            lay.aggregate(agg,reduction,group,&mut f.expressions,&f.rows,span,under.clone())?
                        } else {
                            lay.expression(group,&mut f.expressions,&f.rows,span,under.clone(),condition,remaining)?
                        };
                        match condition {
                            Some(c) => Round::Exact(c,Generation(self.query.conditions.get(c).generation()),id,under),
                            None => Round::Emit(id,under),
                        }
                    }
                }
                _ => vortex_bail!("expected a group of columns"),
            });
            let ask = lay.enter();
            if !self.query.expands() && let Some(Round::Emit(_,rows)) = &f.round { f.reserve(rows.count()); }
            if let Some(ask) = ask { return Ok(ask) }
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
            Round::Field(decl,id) => {
                let plan = value(id)?.downcast::<Arc<Plan<false>>>().map_err(|_| vortex_err!("expected column"))?;
                let col = f.path.iter_mut().rev().flat_map(|g| &mut g.columns)
                    .find_map(|(_,c)| c.find(&decl)).ok_or_else(|| vortex_err!("missing column"))?;
                col.plan = col.plan.refined(plan.as_ref().clone())?;
                col.pages.clear();
                col.price.take();
                col.at = col.at.child(0,col.at.rows.clone())?;
                f.slots.hold(&col.at,col.plan.held());
                if col.path.is_some() { self.collect(&col.at,&col.plan,col.path.as_ref(),&mut f.sources); }
            }
            Round::Delete(index,id,under) => {
                let array = f.slots.value(id).and_then(Value::downcast_ref::<vortex_array::ArrayRef>)
                    .ok_or_else(|| vortex_err!("expected flags"))?;
                let gone = array.clone().execute::<BoolArray>(ctx)?.to_mask_fill_null_false(ctx)?;
                let pass = under.as_set().try_intersect_by_rank(&!&gone)?;
                f.rows.settle(start..f.end,None,under.as_set(),&pass);
                f.path[index].pending = f.path[index].pending.difference(&RowSet::from_range(start..f.end));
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
                            self.learn(f,Round::Field(s.at.own,id),start,ctx)?;
                        }
                        return Ok(())
                    }
                    let span = s.at.rows.clone();

                    let runs = if let Some(table) = v.downcast_ref::<ZoneTable>() {
                        if !table.covers(span.end-span.start) { continue }
                        if s.field.is_empty() && table.dtype().is_boolean() {
                            let Some(g) = f.path.iter_mut().find_map(|g| g.columns.iter_mut().any(|(_,c)| c.find(&s.at.own).is_some()).then_some(g)) else { continue };
                            let mut from = span.start;
                            for (i,end) in table.row_ends().iter().enumerate() {
                                let zone = from..span.start+end;
                                from = zone.end;
                                let Ok(z) = table.claim(i,ctx) else { continue };
                                let all = z.min.is_some_and(|v| v.as_bool().value() == Some(true));
                                if all || z.upper.is_some_and(|v| v.0.as_bool().value() == Some(false)) {
                                    let rows = RowSet::from_range(zone.clone());
                                    if all { f.rows.settle(zone,None,&rows,&RowSet::empty()); }
                                    g.pending = g.pending.difference(&rows);
                                }
                            }
                            continue
                        }
                        if !crate::fields::Fields::new(self.plan.dtype()).get(&s.field)?.dtype.eq_ignore_nullability(table.dtype()) { continue }
                        if self.aggregate.is_some() {
                            f.answers.tables.push((s.field.clone(),span.clone(),v.clone().downcast::<ZoneTable>().unwrap()));
                            if s.targets.is_empty() { continue }
                        }
                        let Ok(runs) = Runs::zones(s.field.clone(),span.start,table,ctx) else { continue };
                        runs
                    } else {
                        let c = self.query.conditions.get(s.targets[0]);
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
            Round::Emit(id,under) => {
                if let Some(agg) = &self.aggregate {
                    f.answers.observe(agg,f.slots.value(id).unwrap(),ctx)?;
                }
                if self.query.expands() {
                    let Some(array) = f.slots.value(id).and_then(Value::downcast_ref::<vortex_array::ArrayRef>) else {
                        f.closed = Some((Rows::empty(),None));
                        return Ok(())
                    };
                    f.reserve(array.len() as u64);
                }
                f.closed = Some((under,Some(id)));
            }
        }
        Ok(())
    }
}
